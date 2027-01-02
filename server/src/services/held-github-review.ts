// Fork: a superseded review may release only an independent, still-current request.
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, chatGitHubReviews, companies, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { FRESH_CONTINUATION_SUPERSEDED_KEY } from "../agent-run-cancellation.js";
import { acceptedPushPending } from "./chat-channels/github/waiting-review.js";
import { logger } from "../middleware/logger.js";
import { reviewWakeCandidates, supersedingReviewWakeSql } from "./fresh-continuation-eligibility.js";
import { readDeferredReviewHead } from "./durable-chat-wakeup.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "./issue-queued-comment-queue.js";

type Scope = { companyId: string; runId: string };
type Batch = {
  id: string;
  siblings: { id: string; head: string; independent: boolean }[];
};

export type HeldReviewObservation = { batch: Batch; head: string | null; reads: number };
class HeadRequired extends Error {
  constructor(readonly batch: Batch, readonly queued = false) { super("The review needs the current pull request head"); }
}

// Only read the provider once the hold is otherwise ready. Drop the locks
// first, then re-run the same admission checks against the exact snapshot.
export async function withHeldReviewHead<T>(db: Db, companyId: string, decide: (observed?: HeldReviewObservation) => Promise<T>) {
  let observed: HeldReviewObservation | undefined;
  while (true) try { return await decide(observed); } catch (error) {
    if (!(error instanceof HeadRequired)) throw error;
    const head = await Promise.resolve(readDeferredReviewHead(db, companyId, error.batch.id)).catch(cause => {
      if (!error.queued) throw cause;
      logger.warn({ requestId: error.batch.id }, "Could not confirm a replacement review before dispatch");
      return null;
    });
    observed = { batch: error.batch, head, reads: (observed?.reads ?? 0) + 1 };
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

type ReviewScope = Scope & { agentId: string; issueId: string };
type Candidate = { id: string; head: string; sourceHead: string; independent: boolean };

// A delivery ID, not a head SHA, identifies a request. Delivery order need not be push order.
// In particular, a promoted B can have an older sibling C that was pushed *over* B.
export async function waitingReviews(tx: Db, scope: ReviewScope, lock = false) {
  const candidates = reviewWakeCandidates(sql`task.id`, lock, sql`
      prior.state = 'processed' and not (prior.normalized_event ? 'githubManual')
      and not (newer.normalized_event ? 'githubManual')
      and wake.requested_by_actor_type in ('user', 'system')
      and wake.requested_by_actor_type = replacement.payload->>'requestedByActorType'
      and wake.run_id is null and wake.status = 'deferred_issue_execution'`);
  return [...await tx.execute<Candidate>(sql`
    select candidate.id, candidate.head, candidate."sourceHead", candidate.head <> candidate."sourceHead" as independent
    from ${heartbeatRuns} source
    join ${issues} task on task.company_id = source.company_id and task.id = ${scope.issueId}
      and task.assignee_agent_id = source.agent_id and (task.execution_run_id = source.id or task.execution_run_id is null)
      and source.context_snapshot->>'issueId' = task.id::text
    cross join lateral (${candidates}) candidate
    where source.id = ${scope.runId} and source.company_id = ${scope.companyId} and source.agent_id = ${scope.agentId}
      and source.status in ('queued','running') and candidate.live and candidate.head <> '' and candidate."sourceHead" <> ''
    order by candidate.created_at desc, candidate.id desc`)];
}

async function retireReviews(tx: Db, scope: ReviewScope, ids: string[], now: Date, original?: string) {
  const retired = ids.length ? (await tx.update(agentWakeupRequests)
    .set({ status: "skipped", error: "github_review_superseded", finishedAt: now, updatedAt: now })
    .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
      inArray(agentWakeupRequests.id, ids), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)))
    .returning({ id: agentWakeupRequests.id })).map(row => row.id) : [];
  if (original) retired.push(original);
  if (!retired.length) return;
  await tx.update(chatGitHubReviews).set({ state: "superseded", updatedAt: now })
    .where(and(eq(chatGitHubReviews.companyId, scope.companyId), eq(chatGitHubReviews.issueId, scope.issueId),
      eq(chatGitHubReviews.state, "queued"), isNull(chatGitHubReviews.assessment),
      inArray(chatGitHubReviews.deliveryId, tx.select({ id: sql<string>`${chatActions.deliveryId}::text` }).from(chatActions)
        .where(and(eq(chatActions.companyId, scope.companyId), inArray(chatActions.id, retired))))));
}

// A comment may have joined an unopposed review. The queue always saved its original
// receipt, even for an agent. Give it back before retiring or stopping that run.
async function releaseReviewComments(tx: Db, scope: ReviewScope, now: Date) {
  return tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", runId: null, finishedAt: null, updatedAt: now,
    reason: "issue_execution_deferred",
  }).where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
    eq(agentWakeupRequests.runId, scope.runId), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' in ('issue_commented','issue_comment_mentioned','issue_reopened_via_comment')`,
    sql`exists (select 1 from ${issueComments} message where message.company_id = ${scope.companyId} and message.issue_id = ${scope.issueId}
      and message.id::text = ${agentWakeupRequests.payload}->>'commentId' and message.deleted_at is null
      and ((message.author_type = 'user' and message.author_user_id = ${agentWakeupRequests.requestedByActorId})
        or (message.author_type = 'agent' and message.author_agent_id::text = ${agentWakeupRequests.requestedByActorId})))`))
    .returning({ id: agentWakeupRequests.id, commentId: sql<string>`${agentWakeupRequests.payload}->>'commentId'` });
}

// A push can land after claim but before the first review tool. Even a successful
// process exit in response to "superseded" did not answer those comments. Use the
// same give-back record that deliveredQueuedCommentIds reads for a returned steer.
export async function returnStoppedReviewComments(db: Db, scope: ReviewScope) {
  await db.transaction(async tx => {
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, scope.companyId),
      eq(issues.id, scope.issueId), eq(issues.executionRunId, scope.runId))).for("update");
    if (!task) return;
    const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId),
      eq(heartbeatRuns.agentId, scope.agentId), eq(heartbeatRuns.status, "running"),
      sql`not exists (select 1 from ${chatGitHubReviews} begun where begun.company_id = ${scope.companyId}
        and begun.run_id = ${scope.runId})`)).for("update");
    if (!run) return;
    const now = new Date();
    const returned = await releaseReviewComments(tx as unknown as Db, scope, now);
    if (!returned.length) return;
    const releases = Object.fromEntries(returned.map(row => [row.commentId, { wakeId: row.id, at: now.toISOString(), reason: "github_review_superseded" }]));
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || jsonb_build_object('steeredWakeReleases', coalesce(${heartbeatRuns.resultJson}->'steeredWakeReleases', '{}'::jsonb)
        || ${JSON.stringify(releases)}::jsonb)`, updatedAt: now }).where(eq(heartbeatRuns.id, run.id));
  });
}

// At claim retire only duplicates of the winner. Keep alternatives until begin_review
// confirms the head: a stale GET must not erase the only request for the actual tip.
export async function selectWaitingReview(tx: Db, scope: ReviewScope & { wakeId: string }, now: Date, observed?: HeldReviewObservation) {
  const pending = await acceptedPushPending(tx, scope);
  if (pending === undefined) return null;
  if (pending) return "pending";
  const siblings = await waitingReviews(tx, scope, true);
  if (!siblings.length) return null;
  const different = siblings.find(row => row.independent);
  if (different) {
    const batch = { id: different.id, siblings };
    if (!observed || JSON.stringify(batch) !== JSON.stringify(observed.batch)) {
      // No decision under continuous pushes. Their settlement wakes dispatch again.
      if (observed && observed.reads >= 3) return "pending";
      throw new HeadRequired(batch, true);
    }
    await releaseReviewComments(tx, scope, now);
  }
  const replacement = siblings.find(row => row.independent && row.head === observed?.head);
  const duplicates = siblings.filter(row => replacement ? row.id !== replacement.id && row.head === replacement.head : !row.independent);
  await separateReviewComments(tx, scope, { id: scope.wakeId, siblings: siblings.map(row => row.id) }, now);
  await retireReviews(tx, scope, duplicates.map(row => row.id), now, replacement ? scope.wakeId : undefined);
  return { replacement: replacement?.id, separate: Boolean(different) };
}

// The list precedes the provider read. Recheck it under the task lock, not against
// whatever arrived during the call. A failed preflight leaves all alternatives available.
export async function confirmWaitingReviews(db: Db, scope: ReviewScope, before: Candidate[], head: string) {
  if (!before.length) return;
  await db.transaction(async tx => {
    const [owner] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, scope.companyId),
      eq(issues.id, scope.issueId), eq(issues.executionRunId, scope.runId))).for("update");
    if (!owner) return;
    const rows = await waitingReviews(tx as unknown as Db, scope, true);
    const ids = rows.filter(row => row.sourceHead === head && before.some(saved => saved.id === row.id && saved.head === row.head))
      .map(row => row.id);
    if (!ids.length) return;
    const now = new Date();
    await separateReviewComments(tx as unknown as Db, scope, { id: scope.runId, siblings: ids }, now);
    await retireReviews(tx as unknown as Db, scope, ids, now);
  });
}

/** Not every comment on the review's request has a separate receipt of its own. Trying again does not change that. */
export class ReviewCommentsInseparable extends Error {
  constructor() { super("Cannot separate the saved review inputs"); }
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
      throw new ReviewCommentsInseparable();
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
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.errorCode, "github_review_superseded"),
      or(and(eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.resultJson} ? ${FRESH_CONTINUATION_SUPERSEDED_KEY}`),
        and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "cancelled"), isNull(heartbeatRuns.startedAt))),
      sql`${heartbeatRuns.resultJson}->>'supersedingReviewWakeId' = ${agentWakeupRequests.id}::text`))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).limit(1);
  return chosen?.id;
}
