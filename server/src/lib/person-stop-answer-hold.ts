import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db, type heartbeatRuns } from "@paperclipai/db";

/** A Stop handed this answer back unread. Only its author's next Send, Continue or Task Retry can take it. */
export const PERSON_STOP_ANSWER_HOLD = "person_stop_answer";
export const notStopHeldAnswer = sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' is distinct from ${PERSON_STOP_ANSWER_HOLD}`;

export function stopHeldAnswersFor(companyId: string, agentId: string, issueId: string, userId: string) {
  return and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, userId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${PERSON_STOP_ANSWER_HOLD}`,
  );
}

export function isPersonStopHeldAnswer(payload: Record<string, unknown> | null) {
  const wait = payload?.executionWait;
  return payload?.mutation === "interaction" && typeof wait === "object" && wait !== null &&
    "reason" in wait && wait.reason === PERSON_STOP_ANSWER_HOLD;
}

/** A Send that must bring its author's answers cannot join an unrelated turn. */
export function usersWithStopHeldAnswers(wakes: readonly Pick<typeof agentWakeupRequests.$inferSelect, "requestedByActorId" | "payload">[]) {
  return new Set(wakes.flatMap(wake =>
    wake.requestedByActorId && isPersonStopHeldAnswer(wake.payload) ? [wake.requestedByActorId] : []));
}

/** Call only with a fenced, undispatched run. Restore the same receipts, with their original wait and sender. */
export async function restoreUndispatchedAnswers(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "id" | "contextSnapshot">) {
  if (!Array.isArray(run.contextSnapshot?.stopHeldAnswerIds)) return;
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null,
    finishedAt: null, updatedAt: new Date() }).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${PERSON_STOP_ANSWER_HOLD}`,
  ));
}
