import { and, desc, eq, isNotNull, sql } from "drizzle-orm";
import { issueThreadInteractions, type Db } from "@paperclipai/db";
import type { NativeStatusDecision } from "./status-arbiter.js";

/** A reviewer leaves a completion review round only by a person's dismissal of its card or a withdrawal (by a person or an
 * agent). The round's own renewal retires old cards with no actor, so that is not a leaving. A rejection is not one either. */
export function leftNativeReviewerCondition() {
  return sql`(${issueThreadInteractions.payload}->'target'->>'key' = 'native_completion_review'
    and (${issueThreadInteractions.dismissedAt} is not null or (${issueThreadInteractions.status} = 'cancelled'
      and ${issueThreadInteractions.result}->>'outcome' = 'withdrawn'
      and (${issueThreadInteractions.resolvedByUserId} is not null or ${issueThreadInteractions.resolvedByAgentId} is not null))))`;
}

export const NATIVE_REVIEW_REJECTED_NOT_RESUBMITTED_REASON = "native_review_rejected_not_resubmitted";

/** True when the task's latest completion review is a rejection that is still on the task: the reviewer sent the work back
 * and no later review was requested. A card a person dismissed is no longer a decision on the task. */
export async function latestNativeCompletionReviewRejected(db: Pick<Db, "select">, scope: { companyId: string; issueId: string }) {
  const [latest] = await db.select({ status: issueThreadInteractions.status, dismissedAt: issueThreadInteractions.dismissedAt })
    .from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
      sql`${issueThreadInteractions.payload}->'target'->>'key' = 'native_completion_review'`))
    .orderBy(desc(issueThreadInteractions.createdAt), desc(issueThreadInteractions.id)).limit(1);
  return latest?.status === "rejected" && latest.dismissedAt === null;
}

/** The agents that left a completion review round on this task. Only a person puts one back. */
export async function leftNativeReviewers(tx: Db, scope: { companyId: string; issueId: string }) {
  const rows = await tx.selectDistinct({ agentId: issueThreadInteractions.addresseeAgentId }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, scope.companyId), eq(issueThreadInteractions.issueId, scope.issueId),
    isNotNull(issueThreadInteractions.addresseeAgentId), leftNativeReviewerCondition()));
  return new Set(rows.map(row => row.agentId as string));
}

/** No decision asks a reviewer that left again, whether the ask comes from a renewal or from the worker's own new request. A
 * decision whose every asked reviewer left keeps the task in review with nothing bound. */
export async function withoutLeftNativeReviewers(tx: Db, input: { companyId: string; issueId: string; decision: NativeStatusDecision }) {
  if (!input.decision.effects.some(effect => effect.kind === "bind_reviewer" && effect.ownerAgentId)) return input.decision;
  const left = await leftNativeReviewers(tx, input);
  if (!left.size) return input.decision;
  return { ...input.decision, effects: input.decision.effects.filter(effect =>
    !(effect.kind === "bind_reviewer" && effect.ownerAgentId && left.has(effect.ownerAgentId))) };
}
