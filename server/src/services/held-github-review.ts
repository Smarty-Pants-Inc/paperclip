// Fork: a superseded review may release only an independent, still-current request.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, companies, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { supersedingReviewWakeSql } from "./fresh-continuation-eligibility.js";
import { readDeferredReviewHead } from "./durable-chat-wakeup.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";
import { undeliveredPersonCommentIds } from "./queued-comment-delivery.js";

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

// A person's board comment may have joined the saved request. Its separate coalesced
// receipt carries its own author, time and original context, whatever its reason: the
// comment can also have reopened the task. Restore that exact receipt, never another
// user's comment under the chat's principal. The system can also have brought a person's
// comment, which leaves no receipt: that one gets a request in its author's name. An
// agent's comment or a chat message stays on the request and holds nothing up.
export async function separateReviewComments(tx: Db, scope: { companyId: string; issueId: string; agentId: string },
  review: { id: string; siblings: string[] }, now: Date) {
  const batch = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), inArray(agentWakeupRequests.id, review.siblings)));
  for (const wake of batch) {
    const own = wake.payload?.wakeCommentId;
    // A comment that a turn already took, or that its author discarded, is not in this list any more. It does not come back.
    const joined = queuedCommentIdsFromWakePayload(wake.payload).filter(id => id !== own);
    // The message of a chat sender with an account, and that of an automatic delivery, also have a person as their author.
    const people = joined.length ? await tx.select({ id: issueComments.id, author: issueComments.authorUserId, at: issueComments.createdAt }).from(issueComments).where(and(
      eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), eq(issueComments.authorType, "user"),
      inArray(issueComments.id, joined.filter(isUuidLike)), sql`not exists (select 1 from ${chatActions} message
        where message.company_id = ${scope.companyId} and message.kind = 'inbound_wakeup'
          and message.payload->>'issueId' = ${scope.issueId} and message.payload->>'commentId' = ${issueComments.id}::text)`)) : [];
    if (!people.length) continue;
    const riders = await tx.select({ receipt: agentWakeupRequests }).from(agentWakeupRequests)
      .innerJoin(issueComments, and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId), inArray(issueComments.id, people.map(({ id }) => id)),
        sql`${issueComments.id}::text = ${agentWakeupRequests.payload}->>'commentId'`))
      .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
        eq(agentWakeupRequests.status, "coalesced"), isNull(agentWakeupRequests.runId),
        eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
        sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`))
      .for("update", { of: agentWakeupRequests });
    const returned = new Map(riders.map(({ receipt }) => [String(receipt.payload!.commentId), receipt]));
    const alone = people.filter(({ id }) => !returned.has(id));
    // Not owed: a comment that a run has had, or that another request of the task carries. A chat request may close as well, so it does not count.
    const owed = new Set(alone.length ? await undeliveredPersonCommentIds(tx, scope.companyId, scope.issueId, scope.agentId, alone.map(({ id }) => id)) : []);
    if (owed.size) for (const { payload } of await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
      inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued", "claimed"]),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
      sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`))) {
      for (const id of queuedCommentIdsFromWakePayload(payload)) owed.delete(id);
    }
    const saved = alone.filter(({ id }) => owed.has(id));
    if (!returned.size && !saved.length) continue;
    for (const [commentId, receipt] of returned) {
      const { coalescedIntoWakeupRequestId: _parent, ...payload } = receipt.payload!;
      await notifyDeferredExecutionWork(tx, { companyId: scope.companyId, requestId: receipt.id });
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", finishedAt: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload(payload, [commentId]) })
        .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, receipt.id)));
    }
    for (const comment of saved) {
      const id = randomUUID();
      await notifyDeferredExecutionWork(tx, { companyId: scope.companyId, requestId: id });
      // Its time is the comment's, so it keeps its place in the line.
      await tx.insert(agentWakeupRequests).values({ id, companyId: scope.companyId, agentId: scope.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: comment.author,
        requestedAt: comment.at, updatedAt: now, idempotencyKey: `joined-comment:${wake.id}:${comment.id}`,
        payload: withQueuedCommentIdsInWakePayload({ issueId: scope.issueId, mutation: "comment", _paperclipWakeContext: { issueId: scope.issueId,
          taskId: scope.issueId, source: "issue.comment", wakeReason: "issue_commented" } }, [comment.id]) });
    }
    const kept = [own, ...joined].filter((id): id is string => typeof id === "string" && !returned.has(id) && !owed.has(id));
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
