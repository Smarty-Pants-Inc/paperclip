import { and, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { agentWakeupRequests, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";

const NO_SUMMARY_PLACEHOLDER = "Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).";
const record = (value: unknown): Record<string, unknown> => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {});

/**
 * A person's message steered into a running chat turn is acknowledged by the provider, and the ACK cancels the message's own wake (queued-comment-board-postgres.ts: nothing else
 * owns it any more, the live turn does). The turn owns it only until the run ends: when the run ends without a reply that COVERS the message, the message would be left with no reply
 * and no wake.
 *
 * Covered means: the run's exact reply receipt names it (continuousReplies), or the run saved a reply of its own AFTER the acknowledgement (the model saw the message when it wrote it).
 * A reply saved before the acknowledgement was written without it and covers nothing new.
 *
 * For each acknowledged message that is not covered, its cancelled wake is released ONCE: the wake goes back to `deferred_issue_execution` and the release drain that follows the run's end
 * promotes it as any deferred wake, in the kept conversation (the next run reads the session, including the cut turn's tool results). The run records the release
 * (`steeredWakeReleases`), so a second end of the same run releases nothing. Returns the comment ids released.
 */
export async function releaseUncoveredSteeredWakes(db: Db, input: { companyId: string; runId: string; now?: Date }): Promise<string[]> {
  const now = input.now ?? new Date();
  return db.transaction(async tx => {
    const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, resultJson: heartbeatRuns.resultJson })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).for("update");
    if (!run) return [];
    const result = record(run.resultJson);
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    if (acknowledgements.length === 0) return [];
    const released = record(result.steeredWakeReleases);
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    for (const ack of acknowledgements) {
      if (released[ack.commentId] || !ack.queueId || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      if (replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId))) continue;
      const [message] = await tx.select({ id: issueComments.id, issueId: issueComments.issueId }).from(issueComments).where(and(
        eq(issueComments.id, ack.commentId), eq(issueComments.companyId, input.companyId), isNull(issueComments.deletedAt),
        sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId)));
      if (!message) continue;
      const [reply] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, message.issueId), eq(issueComments.createdByRunId, run.id),
        eq(issueComments.authorAgentId, run.agentId), isNull(issueComments.deletedAt), gt(issueComments.createdAt, ack.acknowledgedAt),
        sql`btrim(${issueComments.body}) <> ''`, sql`${issueComments.body} <> ${NO_SUMMARY_PLACEHOLDER}`,
        // Prose written before a card is display only: it covers no message.
        sql`coalesce(${issueComments.clientRequestId}, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}`)).limit(1);
      if (reply) continue;
      const [wake] = await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.id, ack.queueId), eq(agentWakeupRequests.companyId, input.companyId))).for("update");
      if (!wake || (wake.status !== "cancelled" && wake.status !== "deferred_issue_execution")) continue;
      // The wake takes the message back, in order. A wake that still waits (a merged wake that kept an older message when this one was steered out of it) keeps its pending messages; a cancelled
      // wake's saved ids are stale (a Discard of the last one left empties it and keeps them), so it takes only the message this release owes. Either way the ids are rebuilt from the messages
      // that still exist: a deleted message is never put back, and the rest are in creation order.
      const wanted = [...new Set([...(wake.status === "deferred_issue_execution" ? queuedCommentIdsFromWakePayload(wake.payload) : []), ack.commentId])];
      const live = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
        inArray(issueComments.id, wanted), isNull(issueComments.deletedAt))).orderBy(issueComments.createdAt, issueComments.id);
      if (!live.some(row => row.id === ack.commentId)) continue;
      const payload = withQueuedCommentIdsInWakePayload({ ...record(wake.payload), steeredWakeReleasedFromRun: run.id }, live.map(row => row.id));
      await tx.update(agentWakeupRequests).set({
        status: "deferred_issue_execution", finishedAt: null, error: null, updatedAt: now, payload,
      }).where(eq(agentWakeupRequests.id, wake.id));
      released[ack.commentId] = { wakeId: wake.id, at: now.toISOString() };
      done.push(ack.commentId);
    }
    if (done.length > 0) {
      await tx.update(heartbeatRuns).set({ resultJson: { ...result, steeredWakeReleases: released }, updatedAt: now })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, input.companyId)));
    }
    return done;
  });
}
