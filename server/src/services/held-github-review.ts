// Fork: a superseded review may release only an independent, still-current request.
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, chatGitHubReviews, companies, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { reviewWakeCandidates, supersedingReviewWakeSql } from "./fresh-continuation-eligibility.js";
import { readDeferredReviewHead } from "./durable-chat-wakeup.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";

type Scope = { companyId: string; runId: string };
type Batch = {
  id: string;
  siblings: { id: string; head: string; independent: boolean }[];
};

export type HeldReviewObservation = { batch: Batch; head: string | null };
class HeadRequired extends Error {
  constructor(readonly batch: Batch, readonly queued = false) { super("The review needs the current pull request head"); }
}

// Only read the provider once the hold is otherwise ready. Drop the locks
// first, then re-run the same admission checks against the exact snapshot.
export async function withHeldReviewHead<T>(db: Db, companyId: string, decide: (observed?: HeldReviewObservation) => Promise<T>) {
  try { return await decide(); } catch (error) {
    if (!(error instanceof HeadRequired)) throw error;
    let head: string | null;
    try {
      head = await readDeferredReviewHead(db, companyId, error.batch.id);
    } catch (cause) {
      if (!error.queued) throw cause;
      // Fork: a refusal for B is not a permanent claim rejection for A.
      // Without a confirmed replacement leave the decision to the review tools.
      logger.warn({ requestId: error.batch.id }, "Could not confirm the replacement GitHub review before dispatch");
      head = null;
    }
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

// Fork: the caller owns the task, original wake and unstarted run. A manual
// mention has no automatic pull identity; never infer it from a PR thread.
// Reuse Stop's live-head read outside the locks, then lock the receipts again.
export async function queuedReviewReplacement(tx: Db,
  scope: Scope & { issueId: string; agentId: string; wakeId: string; commentId: string },
  now: Date, observed?: HeldReviewObservation) {
  const candidates = reviewWakeCandidates(sql`task.id`, true, sql`
      source.status = 'queued' and source.started_at is null and source.wakeup_request_id = ${scope.wakeId}
      and original.payload->>'commentId' = ${scope.commentId} and prior.state = 'processed'
      and wake.requested_by_actor_type in ('user', 'system')
      and wake.requested_by_actor_type = replacement.payload->>'requestedByActorType'
      and not (prior.normalized_event ? 'githubManual') and not (newer.normalized_event ? 'githubManual')
      and not (wake.payload ? 'githubSteering') and wake.run_id is null and wake.status = 'deferred_issue_execution'`);
  const rows = await tx.execute<Batch["siblings"][number]>(sql`
    select candidate.id, candidate.head, candidate.independent from ${heartbeatRuns} source
    join ${issues} task on task.company_id = source.company_id and task.execution_run_id = source.id
      and task.assignee_agent_id = source.agent_id and task.id = ${scope.issueId}
    cross join lateral (${candidates}) candidate
    where source.company_id = ${scope.companyId} and source.id = ${scope.runId} and source.agent_id = ${scope.agentId}
      and candidate.live and candidate.independent is not null
    order by candidate.created_at desc, candidate.id desc`);
  if (!rows.length) return null;
  const newer = rows.find(row => row.independent);
  let selected: string | null = null;
  if (newer) {
    const batch = { id: newer.id, siblings: [...rows] };
    if (!observed) throw new HeadRequired(batch, true);
    // A withdrawal or another push during the read invalidates that decision.
    if (JSON.stringify(batch) !== JSON.stringify(observed.batch)) return "changed";
    const current = rows.find(row => row.head === observed.head);
    if (!current) return null;
    // A → B → A: keep the queued A, but retire both later receipts.
    selected = current.independent ? current.id : null;
  }
  // Repeated deliveries of the same head need only the original run. For a
  // replacement, leave exactly its receipt for ordinary inbound authorization.
  const siblings = rows.map(row => row.id);
  await separateReviewComments(tx, scope, { id: selected ?? scope.wakeId, siblings }, now);
  const skipped = siblings.filter(id => id !== selected);
  if (skipped.length) await tx.update(agentWakeupRequests)
    .set({ status: "skipped", error: "github_review_superseded", finishedAt: now, updatedAt: now })
    .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
      inArray(agentWakeupRequests.id, skipped), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)));
  if (selected) skipped.push(scope.wakeId);
  await tx.update(chatGitHubReviews).set({ state: "superseded", updatedAt: now })
    .where(and(eq(chatGitHubReviews.companyId, scope.companyId), eq(chatGitHubReviews.issueId, scope.issueId),
      eq(chatGitHubReviews.state, "queued"), isNull(chatGitHubReviews.assessment),
      inArray(chatGitHubReviews.deliveryId, tx.select({ id: sql<string>`${chatActions.deliveryId}::text` }).from(chatActions)
        .where(and(eq(chatActions.companyId, scope.companyId), inArray(chatActions.id, skipped))))));
  return selected;
}

// A board message may have joined the deferred review. Its separate coalesced
// receipt carries its own author, time and original context. Restore that exact
// receipt, never another user's comment under the GitHub principal.
export async function separateReviewComments(tx: Db, scope: { companyId: string; issueId: string; agentId: string },
  review: { id: string; siblings: string[] }, now: Date) {
  const batch = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId),
    eq(agentWakeupRequests.agentId, scope.agentId), inArray(agentWakeupRequests.id, review.siblings)));
  for (const wake of batch) {
    const own = wake.payload?.wakeCommentId;
    const others = queuedCommentIdsFromWakePayload(wake.payload).filter(id => id !== own);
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
      throw new Error("Cannot separate the saved review inputs");
    }
    for (const { receipt } of riders) {
      const { coalescedIntoWakeupRequestId: _parent, ...payload } = receipt.payload!;
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", finishedAt: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload(payload, [String(payload.commentId)]) }).where(eq(agentWakeupRequests.id, receipt.id));
    }
    await tx.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(wake.payload, [own]), updatedAt: now })
      .where(eq(agentWakeupRequests.id, wake.id));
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
