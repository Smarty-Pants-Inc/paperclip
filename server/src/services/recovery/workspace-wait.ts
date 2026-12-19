import { agentWakeupRequests, heartbeatRuns, type Db, type issues } from "@paperclipai/db";
import { pendingParkedInputCondition } from "../native-runtime/native-predispatch-input.js";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, gt, sql } from "drizzle-orm";
import { recordedUserStop, userStopBoundaryAt } from "../run-cancellation.js";
import { hasUnansweredInputSinceStart } from "../native-runtime/native-response-wake-wait.js";
import { personStopOutcome } from "../person-stop-result.js";
import { recoveryRunContextColumn, recoveryRunVersionColumn } from "./run-context-read.js";
import { recoveryRunResultColumn } from "./run-result-read.js";

export const issueRunColumns = {
  id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
  error: heartbeatRuns.error, errorCode: heartbeatRuns.errorCode, contextSnapshot: recoveryRunContextColumn,
  rowVersion: recoveryRunVersionColumn, livenessState: heartbeatRuns.livenessState, resultJson: recoveryRunResultColumn,
  startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt, finishedAt: heartbeatRuns.finishedAt,
  retryOfRunId: heartbeatRuns.retryOfRunId, scheduledRetryReason: heartbeatRuns.scheduledRetryReason,
  runnerProfileJson: heartbeatRuns.runnerProfileJson, runtimeMode: heartbeatRuns.runtimeMode, controllerBootId: heartbeatRuns.controllerBootId,
};

export async function readWorkspaceWait(db: Db,
  issue: Pick<typeof issues.$inferSelect, "companyId" | "id" | "conversationAgentId" | "conversationSessionGeneration">,
  waiter: { id: string; agentId: string; status: string; resultJson?: unknown }, holderId: string) {
  if (!isUuidLike(holderId) || holderId === waiter.id) return null;
  // The failure's issueId identifies the waiter, not the holder. A child
  // sharing its parent's workspace still needs the normal configuration step.
  const [holder] = await db.select({ ...issueRunColumns,
    acknowledgements: sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'`,
    parked: sql<boolean>`exists (select 1 from ${agentWakeupRequests} where
      ${pendingParkedInputCondition(issue, { companyId: issue.companyId, agentId: waiter.agentId })})`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, holderId),
    sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.nativeIssueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId') = ${issue.id}`));
  if (!holder) return null;
  // A stopped runner may fail closed instead of reaching cancelled. A later
  // user wake bound to this waiter is new direction; an automatic retry or
  // a comment without an admitted wake cannot overrule the recorded Stop.
  const waiterStop = recordedUserStop({ status: waiter.status, resultJson: waiter.resultJson as typeof holder.resultJson });
  const holderStop = recordedUserStop(holder);
  let stopped = Boolean(personStopOutcome(waiter.resultJson) || personStopOutcome(holder.resultJson) || waiterStop);
  if (!stopped && holderStop) {
    const boundary = userStopBoundaryAt(holder);
    const [newRequest] = boundary ? await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.wakeupRequestId, agentWakeupRequests.id))
      .where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, waiter.id),
        eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, waiter.agentId),
        eq(agentWakeupRequests.runId, waiter.id), eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`, gt(agentWakeupRequests.requestedAt, boundary))).limit(1) : [];
    stopped = !newRequest;
  } else if (holder.status === "cancelled" && (holder.errorCode === "operator_interrupted"
    || ["user", "board"].includes(String(holder.resultJson?.cancelledByActorType)))) stopped = true;
  const owed = !stopped && (holder.parked || Boolean(holder.startedAt && await hasUnansweredInputSinceStart(db,
    { companyId: issue.companyId, issueId: issue.id, agentId: holder.agentId }, holder.startedAt,
    { ...holder.resultJson, queuedSteeringAcknowledgements: holder.acknowledgements })));
  return { holder, stopped, owed };
}
