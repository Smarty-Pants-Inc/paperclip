import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";

/** A recorded turn owns the same hold's level-triggered readiness, not any
 * saved messages. Admission still adopts those with their original authors. */
export async function foldReplayReadiness(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; runId: string; actionId: string;
}, now: Date) {
  await tx.update(agentWakeupRequests).set({ status: "coalesced", finishedAt: now, updatedAt: now,
    payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ coalescedIntoFreshContinuationOf: input.runId })}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.reason, "issue_blockers_resolved"), eq(agentWakeupRequests.requestedByActorType, "system"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${input.actionId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`,
      sql`${agentWakeupRequests.requestedByActorId} = 'native-status-wake-dispatch:' || (${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusWakeIntentId}')`));
}
