import { agentWakeupRequests, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, eq, sql } from "drizzle-orm";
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

// A parked message is input for the next opening, not a worker that can start it.
export function parkedWorkspaceInput(waiterId: string) {
  return sql`${agentWakeupRequests.status} = 'deferred_issue_execution' and ${agentWakeupRequests.runId} is null
    and ${agentWakeupRequests.idempotencyKey} = ${`continuous-unanswered:${waiterId}`}
    and ${agentWakeupRequests.payload}->>'preDispatchSourceRunId' = ${waiterId}
    and ${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`;
}

export async function readWorkspaceWait(db: Db, issue: { companyId: string; id: string },
  waiter: { id: string; agentId: string; resultJson?: unknown }, holderId: string) {
  if (!isUuidLike(holderId) || holderId === waiter.id) return null;
  // The failure's issueId identifies the waiter, not the holder. A child
  // sharing its parent's workspace still needs the normal configuration step.
  const [holder] = await db.select({ ...issueRunColumns,
    acknowledgements: sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'`,
    parked: sql<boolean>`exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${issue.companyId}
      and ${agentWakeupRequests.agentId} = ${waiter.agentId} and ${agentWakeupRequests.payload}->>'issueId' = ${issue.id}
      and ${parkedWorkspaceInput(waiter.id)})`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.id, holderId),
    sql`coalesce(${heartbeatRuns.issueId}::text, ${heartbeatRuns.nativeIssueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId', ${heartbeatRuns.contextSnapshot}->>'taskId') = ${issue.id}`));
  if (!holder) return null;
  const stopped = Boolean(personStopOutcome(waiter.resultJson) || personStopOutcome(holder.resultJson))
    || (holder.status === "cancelled" && (holder.errorCode === "operator_interrupted"
      || ["user", "board"].includes(String(holder.resultJson?.cancelledByActorType))));
  const owed = !stopped && (holder.parked || Boolean(holder.startedAt && await hasUnansweredInputSinceStart(db,
    { companyId: issue.companyId, issueId: issue.id }, holder.startedAt,
    { ...holder.resultJson, queuedSteeringAcknowledgements: holder.acknowledgements })));
  return { holder, stopped, owed };
}
