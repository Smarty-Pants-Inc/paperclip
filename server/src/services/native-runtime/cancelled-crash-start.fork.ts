import { and, desc, eq, isNull, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

type Task = Pick<typeof issues.$inferSelect, "status" | "statusVersion" | "lastStatusDecisionId">;
export type CancelledCrashStart = { id: string; evidence: Record<string, unknown>; runId: string; byPerson: boolean };

/** Fork: the one further start in the same conversation after a crash was given to a run that was cancelled while it still waited. That
 * run opened nothing, so the start is still to be had. This starts nothing: only a run that is made anyway asks. Caller holds the task lock. */
export async function cancelledCrashStart(tx: Db, input: { companyId: string; issueId: string; agentId: string }): Promise<CancelledCrashStart | null> {
  const evidence = issueRecoveryActions.evidence;
  const [row] = await tx.select({ id: issueRecoveryActions.id, evidence, runId: heartbeatRuns.id,
    // A Pause can cancel the waiting Retry without a user on that cancellation. It does not undo the person's Stop of this same start.
    byPerson: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->>'cancelledByActorType' = 'user', false) or exists (
      select 1 from heartbeat_runs prior where prior.company_id = ${input.companyId} and prior.issue_id = ${input.issueId}
        and prior.agent_id = ${input.agentId} and prior.created_at < ${heartbeatRuns.createdAt}
        and prior.retry_of_run_id = ${heartbeatRuns.retryOfRunId} and prior.context_snapshot->>'recoveryActionId' = ${issueRecoveryActions.id}::text
        and prior.status = 'cancelled' and prior.started_at is null and prior.native_session_id is null
        and prior.runner_instance_id is null and prior.session_id_after is null and prior.result_json->>'cancelledByActorType' = 'user')` })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.agentId, issueRecoveryActions.returnOwnerAgentId), sql`${heartbeatRuns.id}::text = ${evidence}->>'continuationRunId'`))
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, input.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), eq(issueRecoveryActions.ownerType, "system"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${evidence}->>'continuationDelivery' = 'delivered'`,
      eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.startedAt), isNull(heartbeatRuns.nativeSessionId),
      isNull(heartbeatRuns.runnerInstanceId), isNull(heartbeatRuns.sessionIdAfter)))
    .orderBy(desc(sql`${evidence}#>>'{freshContinuation,recordedAt}'`)).limit(1).for("update", { of: issueRecoveryActions });
  if (!row || await personAskedForNewConversation(tx, input, (row.evidence.executionReconciliation as { runId?: unknown } | undefined)?.runId)) return null;
  return row;
}

/** Whether a person has asked for a new conversation since the run that crashed was made. No start has carried that out, or it would stand
 * between (undeliveredContinuation): it stays the person's word, also when the run that was to do it was cancelled in the queue. It can have come
 * as a run, as a request that waited behind one or was joined to it, or as /new in a chat. A Retry asks for a new conversation only by its
 * form, and so does what follows a run that did not end (freshOnlyAfterUnfinishedRun). */
async function personAskedForNewConversation(tx: Db, { companyId, issueId, agentId }: { companyId: string; issueId: string; agentId: string }, crashedRunId: unknown): Promise<boolean> {
  if (typeof crashedRunId !== "string") return false;
  const since = sql`(select crashed.created_at from heartbeat_runs crashed where crashed.company_id = ${companyId} and crashed.id::text = ${crashedRunId})`;
  const asks = (context: SQL) => sql`(${context}->'forceFreshSession' = 'true'::jsonb and ${context}->'freshOnlyAfterUnfinishedRun' is distinct from 'true'::jsonb
    and coalesce(${context}->>'wakeReason', '') not in ('retry_failed_run', 'task_retry'))`;
  const waited = sql`${agentWakeupRequests.payload}->'_paperclipWakeContext'`;
  const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${heartbeatRuns.createdAt} > ${since}`, asks(sql`${heartbeatRuns.contextSnapshot}`))).limit(1);
  if (run) return true;
  const [request] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.requestedAt} > ${since}`, asks(waited))).limit(1);
  if (request) return true;
  const said = await tx.select({ body: issueComments.body }).from(issueComments).innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueComments.issueId),
    eq(issues.conversationUserId, issueComments.authorUserId))).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), sql`${issueComments.body} like '%/new%'`,
    isNull(issueComments.deletedAt), isNull(issueComments.conversationSessionGeneration), sql`${issueComments.createdAt} > ${since}`));
  // As isConversationReset reads it (agent-conversations.ts).
  return said.some(comment => comment.body.trim() === "/new");
}

/** The Stop of a waiting run puts its task back to "todo" (stopped-waiting-task.ts). That is no other decision about the task. */
export function cancelledStartDecisionCurrent(task: Task, { evidence, byPerson }: CancelledCrashStart): boolean {
  return crashDecisionCurrent(task, evidence) || byPerson && task.status === "todo" &&
    task.statusVersion === Number(evidence.crashStatusVersion) + 1 && task.lastStatusDecisionId === evidence.crashStatusDecisionId;
}
