import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";

/**
 * A person's bare Retry of a failed run parks behind that run while the run waits for its own same-run resume (the
 * task stays with the run). When that resume is CLAIMED, the resume is the retry of the run's input, so the parked Retry
 * is saved `coalesced` on the run, in the claiming transaction: nothing is left parked to start once the resumed run
 * finishes and answer the same message a second time.
 *
 * It happens only at the claim. A resume that is refused, deferred or turned into a terminal hold never claims, so the
 * Retry stays parked and explained and starts as before. A Retry that carries anything beyond the person's click (a chat
 * action, a queued chat request, a model choice, a message or confirmation origin, an automatic initiator) stays parked.
 */
export async function joinParkedRetriesToResumedRun(db: Pick<Db, "update">, input: {
  companyId: string; issueId: string; runId: string; now: Date;
}): Promise<string[]> {
  const rows = await db.update(agentWakeupRequests)
    .set({ status: "coalesced", runId: input.runId, finishedAt: input.now, updatedAt: input.now })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.reason, "task_retry"),
      eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.coalescedCount, 0),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}->'taskRetry'->>'schema' = 'paperclip.task-retry.v1'`,
      sql`${agentWakeupRequests.payload}->'taskRetry'->>'sourceRunId' = ${input.runId}`,
      sql`${agentWakeupRequests.payload}->'taskRetry'->>'strategy' = 'evaluate'`,
      sql`(${agentWakeupRequests.payload} - 'issueId' - 'taskRetry' - 'executionWait') = '{}'::jsonb`,
      sql`not (${agentWakeupRequests.payload}->'taskRetry' ?| array['chatActionId', 'queuedChatRequestId', 'modelCorrection',
        'boardMessageOrigin', 'acceptedConfirmationOrigin', 'canonicalIntentId', 'initiatedBy'])`))
    .returning({ id: agentWakeupRequests.id });
  return rows.map(row => row.id);
}
