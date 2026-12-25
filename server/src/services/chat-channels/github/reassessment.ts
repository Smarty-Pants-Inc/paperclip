import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { chatConversations, chatDeliveries, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike, type GitHubReviewEventContext } from "@paperclipai/shared";
import { notifyChatDeliveryWork } from "../../chat-work-notifications.js";
import { deliveryReady, normalizedDeliveryThreadId } from "../inbound/delivery-ledger.js";
import { safeChatWakeAuthorityReason } from "../inbound/wakeup-authorization-error.js";
import type { DbOrTransaction, EndpointRow } from "../runtime-types.js";
import { githubReviewWakeRun, latestReviewStatement, publishedGitHubAssessmentForHead, reviewRecoveryPending } from "./review-check-state.js";
import { isReassessment, otherPathRequestLive, reviewRunEnded, reviewWakeStates, taskBusy, wakeEndedWithoutRun } from "./review-sweep.js";
import { githubPublicationRetry, githubRetryDelay } from "./retry.js";
import { GitHubCompanyPaused, readCurrentGitHubWakeLabels } from "./wake-authority.js";

type Delivery = typeof chatDeliveries.$inferSelect;
const MAX_SAME_HEAD_REQUESTS = 3;

export const reassessmentDetails = {
  reassess_not_author: "Only the pull request author can request reassessment.",
  reassess_head_mismatch: "The marker does not name the current pull request head.",
  head_not_assessed: "This commit has no published assessment or eligible ended review.",
  reassess_head_superseded: "The pull request closed or its head changed before reassessment.",
  reassess_pull_unavailable: "The pull request could not be rechecked. Request another review when the pull is available.",
  reassessment_pending: "A pending review will already see this update.",
  same_head_reassessment_limit: "This commit has reached its limit of three reassessments.",
  fork_head: "The pull request's head is in another repository. Paperclip starts no work for it, so its code never reaches an agent's box.",
};

export { isReassessment };

function head(endpoint: EndpointRow, event: GitHubReviewEventContext) {
  return { companyId: endpoint.companyId, endpointId: endpoint.id, repositoryId: event.repositoryId,
    pullNumber: event.pullNumber, headSha: event.headSha };
}

/** A marker also checks the previous request's linked run and retry handoff. */
export async function reassessmentRefusal(db: Db, endpoint: EndpointRow, event: GitHubReviewEventContext) {
  const target = head(endpoint, event);
  const [conversation] = await db.select({ issueId: chatConversations.issueId }).from(chatConversations).where(and(
    eq(chatConversations.companyId, endpoint.companyId), eq(chatConversations.endpointId, endpoint.id),
    eq(chatConversations.externalThreadId, `github:${event.repository}:${event.pullNumber}`),
  )).orderBy(desc(chatConversations.sessionGeneration)).limit(1);
  const issueId = conversation?.issueId;
  if (issueId && await publishedGitHubAssessmentForHead(db, { ...target, issueId })) return null;
  if (event.event === "reassess") {
    // A live sweep also makes the task busy. Distinguish it from an ordinary
    // first review; the admission claim repeats this check under the head lock.
    if (await otherPathRequestLive(db, endpoint, event)) return "review_in_progress";
    const [latest] = await latestReviewStatement(db).execute(target);
    if (issueId && latest?.issueId === issueId && !await taskBusy(db, endpoint.companyId, issueId) &&
        (await reviewRunEnded(db, latest, true) ||
          (isUuidLike(latest.deliveryId) && await wakeEndedWithoutRun(db, endpoint, latest.deliveryId, true))) &&
        !await reviewRecoveryPending(db, endpoint, latest)) return null;
  }
  return "head_not_assessed";
}

/** Called inside the insert transaction. Concurrent author requests must see
 * the same first receipt even when two servers accept them at once. */
export async function reassessmentDeadline(tx: DbOrTransaction, endpoint: EndpointRow, event: GitHubReviewEventContext,
  windowMs = 60_000) {
  const lock = `github-reassessment:${endpoint.id}:${event.repositoryId}:${event.pullNumber}:${event.headSha}`;
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${lock}, 0))`);
  const context = sql`${chatDeliveries.normalizedEvent}->'githubAutomatic'->'context'`;
  // Both the delivery's default createdAt and now() refer to this transaction.
  const [window] = await tx.select({
    firstMs: sql<number>`floor(extract(epoch from coalesce(min(${chatDeliveries.createdAt}), now())) * 1000)`.mapWith(Number),
  }).from(chatDeliveries).where(and(
    eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.endpointId, endpoint.id),
    inArray(chatDeliveries.state, ["received", "retry"]),
    sql`${context}->>'repositoryId' = ${event.repositoryId} and ${context}->>'pullNumber' = ${String(event.pullNumber)}
      and ${context}->>'headSha' = ${event.headSha} and ${context}->>'event' in ('edited', 'reassess')`,
  ));
  return new Date(window.firstMs + windowMs);
}

async function hasReceipt(db: DbOrTransaction, delivery: Delivery) {
  const [own] = await db.select({ id: chatGitHubReviews.id }).from(chatGitHubReviews).where(and(
    eq(chatGitHubReviews.companyId, delivery.companyId), eq(chatGitHubReviews.endpointId, delivery.endpointId),
    eq(chatGitHubReviews.deliveryId, delivery.id),
  )).limit(1);
  return Boolean(own);
}

async function priorRequestRefusal(db: Db, endpoint: EndpointRow, delivery: Delivery, event: GitHubReviewEventContext) {
  const target = head(endpoint, event);
  const rows = await db.select({
    deliveryId: chatGitHubReviews.deliveryId, admitted: chatGitHubReviews.createdAt, runId: chatGitHubReviews.runId,
    kind: sql<string>`${chatGitHubReviews.event}->>'event'`,
    requestId: sql<string>`${chatGitHubReviews.event}->>'deliveryId'`, started: heartbeatRuns.createdAt,
  }).from(chatGitHubReviews).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, target.companyId),
    eq(heartbeatRuns.id, chatGitHubReviews.runId))).where(and(
    eq(chatGitHubReviews.companyId, target.companyId), eq(chatGitHubReviews.endpointId, target.endpointId),
    eq(chatGitHubReviews.repositoryId, target.repositoryId), eq(chatGitHubReviews.pullNumber, target.pullNumber),
    eq(chatGitHubReviews.headSha, target.headSha), ne(chatGitHubReviews.deliveryId, delivery.id),
  ));
  const wakeState = await reviewWakeStates(db, endpoint, rows.map(row => row.deliveryId).filter(isUuidLike));
  let count = 0;
  for (const row of rows) {
    if (!isUuidLike(row.deliveryId)) continue; // run: rows aren't separate admissions.
    if (row.kind === "edited" || row.kind === "reassess") count++;
    const wake = { companyId: endpoint.companyId, endpointId: endpoint.id, agentId: endpoint.assignedAgentId };
    // Projection repair may supersede a receipt before its wake starts. Conversely,
    // a run can end without ever calling begin_review and binding the receipt.
    const state = wakeState(row.deliveryId);
    const started = row.started ?? (await githubReviewWakeRun(db, {
      ...wake, deliveryId: row.requestId,
    }, state.run))?.createdAt;
    if (!started && state.endedWithoutRun) continue;
    // A steer cannot deliver the request before admission. But it may have
    // reached an older turn long before recovery records the acknowledgement,
    // even while the wake still looks deferred. Only a future read covers us.
    if (row.admitted > delivery.receivedAt || (started && started > delivery.receivedAt) ||
        (!started && !row.runId && !state.steering)) return "reassessment_pending";
  }
  return count >= MAX_SAME_HEAD_REQUESTS ? "same_head_reassessment_limit" : null;
}

/** One decision under the PR conversation lease, before either live or restored processing. */
export async function gateGitHubReassessment(db: Db, fetchImpl: typeof fetch, endpoint: EndpointRow, delivery: Delivery): Promise<"process" | "retry" | "filtered"> {
  const event = (delivery.normalizedEvent.githubAutomatic as { context?: GitHubReviewEventContext } | undefined)?.context;
  if (!event || !isReassessment(event) || await hasReceipt(db, delivery)) return "process";
  let reason: keyof typeof reassessmentDetails | null = null;
  let failedRead: { error: unknown } | undefined;
  try {
    await readCurrentGitHubWakeLabels(db, fetchImpl, { ...head(endpoint, event),
      repository: event.repository, deliveryId: delivery.id });
  } catch (error) {
    const denied = safeChatWakeAuthorityReason(error);
    if (denied === "fork_head") reason = denied;
    else if (denied === "automatic_policy") reason = "reassess_head_superseded";
    else failedRead = { error };
  }
  if (!failedRead) reason ??= await priorRequestRefusal(db, endpoint, delivery, event);
  if (!reason && !failedRead) return "process";
  return db.transaction(async tx => {
    const [current] = await tx.select().from(chatDeliveries).where(and(
      eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.endpointId, endpoint.id),
      eq(chatDeliveries.id, delivery.id),
    )).for("update");
    const now = new Date();
    if (!current || current.state !== delivery.state || !["received", "retry", "processing"].includes(current.state) ||
        normalizedDeliveryThreadId(current) !== normalizedDeliveryThreadId(delivery) || !deliveryReady(current, now)) return "retry";
    if (await hasReceipt(tx, delivery)) return "process";
    await notifyChatDeliveryWork(tx);
    // Read failures have their own durable budget. Delivery attempts belong
    // to task processing and recovery, not to the preflight GET.
    let normalizedEvent = current.normalizedEvent;
    if (failedRead?.error instanceof GitHubCompanyPaused) {
      // No provider request was made. Retain the hold and both budgets.
      await tx.update(chatDeliveries).set({ state: "retry", updatedAt: now,
        nextAttemptAt: new Date(now.getTime() + githubRetryDelay(1)), redactedError: failedRead.error.message,
      }).where(and(eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.id, current.id)));
      return "retry";
    }
    if (failedRead) {
      const previous = normalizedEvent.reassessmentReadAttempts;
      const retry = githubPublicationRetry(failedRead.error, (typeof previous === "number" ? previous : 0) + 1);
      normalizedEvent = { ...normalizedEvent, reassessmentReadAttempts: retry.attempts };
      if (retry.retryable) {
        await tx.update(chatDeliveries).set({ state: "retry", normalizedEvent,
          nextAttemptAt: new Date(retry.retryAt), redactedError: "Waiting to recheck the GitHub pull request.", updatedAt: now,
        }).where(and(eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.id, current.id)));
        return "retry";
      }
      reason = "reassess_pull_unavailable";
    }
    if (!reason) return "process";
    await tx.update(chatDeliveries).set({ state: "filtered", nextAttemptAt: null, updatedAt: now, processedAt: now,
      redactedError: `GitHub ${event.event} ignored. ${reassessmentDetails[reason]}`,
      normalizedEvent: { ...normalizedEvent, filtering: { reason } },
    }).where(and(eq(chatDeliveries.companyId, endpoint.companyId), eq(chatDeliveries.id, current.id)));
    return "filtered";
  });
}
