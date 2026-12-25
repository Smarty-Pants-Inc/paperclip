// Fork: a superseded review may release only an independent, still-current request.
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, chatDeliveries, companies, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { supersedingReviewWakeSql } from "./fresh-continuation-eligibility.js";
import { readDeferredReviewHead } from "./durable-chat-wakeup.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";

type Scope = { companyId: string; runId: string };
type Batch = {
  id: string;
  siblings: { id: string; head: string; independent: boolean }[];
};

export type HeldReviewObservation = { batch: Batch; head: string | null };
class HeadRequired extends Error {
  constructor(readonly batch: Batch) { super("The held review needs the current pull request head"); }
}

// Only read the provider once the hold is otherwise ready. Drop the locks
// first, then re-run the same admission checks against the exact snapshot.
export async function withHeldReviewHead<T>(db: Db, companyId: string, decide: (observed?: HeldReviewObservation) => Promise<T>) {
  try { return await decide(); } catch (error) {
    if (!(error instanceof HeadRequired)) throw error;
    const head = await readDeferredReviewHead(db, companyId, error.batch.id);
    return decide({ batch: error.batch, head });
  }
}

export async function lockHeldReview(tx: Db, scope: Scope, observed?: HeldReviewObservation) {
  const [batch] = await tx.execute<Batch>(sql`select replacement.* from ${heartbeatRuns} source
    join ${companies} company on company.id = source.company_id and company.status = 'active'
    cross join lateral (${supersedingReviewWakeSql(sql`source.native_issue_id`, true)}) replacement
    where source.company_id = ${scope.companyId} and source.id = ${scope.runId}`);
  if (!batch) return null;
  if (!observed) throw new HeadRequired(batch);
  if (!observed.head || JSON.stringify(batch) !== JSON.stringify(observed.batch)) return null;
  // Stop's choice must still be live. A later push can advance it, never rewind it.
  const bound = batch.siblings.findIndex(wake => wake.id === batch.id);
  if (bound < 0) return null;
  const selected = batch.siblings.slice(bound).find(wake => wake.independent && wake.head === observed.head);
  return selected ? { id: selected.id, siblings: batch.siblings.map(wake => wake.id) } : null;
}

/** Not every comment on the review's request has a separate receipt of its own. Trying again does not change that. */
export class ReviewCommentsInseparable extends Error {
  constructor() { super("Cannot separate the saved review inputs"); }
}

// A board message may have joined the deferred review. Its separate coalesced
// receipt carries its own author, time and original context. Restore that exact
// receipt, never another user's comment under the GitHub principal.
export async function separateReviewComments(tx: Db, scope: { companyId: string; issueId: string; agentId: string; closing?: boolean },
  review: { id: string; siblings: string[] }, now: Date) {
  const batch = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), inArray(agentWakeupRequests.id, review.siblings)));
  for (const wake of batch) {
    const own = wake.payload?.wakeCommentId;
    const joined = queuedCommentIdsFromWakePayload(wake.payload).filter(id => id !== own);
    if (!joined.length) continue;
    // Only a person's comment holds up closing an automatic review. A plain chat message keeps its usual close.
    const others = scope.closing ? (await tx.select({ id: issueComments.id }).from(issueComments)
      .innerJoin(chatActions, and(eq(chatActions.companyId, scope.companyId), eq(chatActions.id, wake.id), eq(chatActions.kind, "inbound_wakeup")))
      .innerJoin(chatDeliveries, and(eq(chatDeliveries.companyId, scope.companyId), eq(chatDeliveries.id, chatActions.deliveryId),
        eq(chatDeliveries.endpointId, chatActions.endpointId), sql`${chatDeliveries.normalizedEvent} ? 'githubAutomatic'`))
      .where(and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        eq(issueComments.authorType, "user"), inArray(issueComments.id, joined)))).map(row => row.id) : joined;
    if (!others.length) continue;
    const riders = await tx.select({ receipt: agentWakeupRequests }).from(agentWakeupRequests)
      .innerJoin(issueComments, and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId),
        inArray(issueComments.id, others), sql`${issueComments.id}::text = ${agentWakeupRequests.payload}->>'commentId'`))
      .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
        eq(agentWakeupRequests.status, "coalesced"), isNull(agentWakeupRequests.runId),
        eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.reason, "issue_commented"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
        sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`))
      .for("update", { of: agentWakeupRequests });
    if (typeof own !== "string" || riders.length !== others.length ||
        !others.every(id => riders.some(({ receipt }) => receipt.payload?.commentId === id))) {
      throw new ReviewCommentsInseparable();
    }
    for (const { receipt } of riders) {
      const { coalescedIntoWakeupRequestId: _parent, ...payload } = receipt.payload!;
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", finishedAt: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload(payload, [String(payload.commentId)]) })
        .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, receipt.id)));
    }
    const kept = [own, ...joined.filter(id => !others.includes(id))];
    await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, kept), updatedAt: now })
      .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, wake.id)));
  }
}

// Both the general release and the by-id chat drain run under the task lock.
// Only inbound admission can reauthorize the chosen review. Later arrivals wait
// their turn and are not part of the retired snapshot.
export async function pendingHeldReview(tx: Db, companyId: string, issueId: string, agentId: string) {
  const [chosen] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.errorCode, "github_review_superseded"),
      sql`${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}`,
      sql`${heartbeatRuns.resultJson}->>'supersedingReviewWakeId' = ${agentWakeupRequests.id}::text`))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).limit(1);
  return chosen?.id;
}
