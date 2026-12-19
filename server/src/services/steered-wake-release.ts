import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { unansweredSteeredOpening } from "./conversation-owed-input.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";

const record = (value: unknown): Record<string, unknown> => (value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {});

/**
 * A person's message steered into a running chat turn is acknowledged by the provider, and the ACK cancels the message's own wake (queued-comment-board-postgres.ts: nothing else
 * owns it any more, the live turn does). The turn owns it only until the run ends: when the run ends without a reply that COVERS the message, the message would be left with no reply
 * and no wake.
 *
 * An exact reply receipt or a presented final must name the message. A progress note is never an answer.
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
    if (typeof record(result.personStop).requestedAt === "string") return [];
    const acknowledgements = Object.entries(record(result.queuedSteeringAcknowledgements))
      .flatMap(([commentId, value]) => { const ack = record(value); return ack.status === "acknowledged" ? [{ commentId, queueId: typeof ack.queueId === "string" ? ack.queueId : null,
        turnId: typeof ack.turnId === "string" && ack.turnId.length > 0 ? ack.turnId : null,
        acknowledgedAt: typeof ack.acknowledgedAt === "string" ? new Date(ack.acknowledgedAt) : null }] : []; });
    if (acknowledgements.length === 0) return [];
    const released = record(result.steeredWakeReleases);
    const replyReceipts = Object.values(record(result.continuousReplies)).map(value => record(value).questionCommentIds);
    const done: string[] = [];
    // The opening wake was consumed by this run, not cancelled by the steer. Retain its history and
    // create one normal deferred request for the still-owed opening under the same run lock.
    const opening = await unansweredSteeredOpening(tx, input.companyId, run.id);
    if (opening && !released[opening.commentId]) {
      const { issueId, commentId, userId } = opening;
      const [wake] = await tx.insert(agentWakeupRequests).values({
        companyId: input.companyId, agentId: run.agentId, source: "on_demand", triggerDetail: "manual",
        reason: "issue_commented", status: "deferred_issue_execution", requestedAt: now,
        requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `conversation-comment:${commentId}`,
        payload: { issueId, commentId, steeredWakeReleasedFromRun: run.id, _paperclipWakeContext: {
          issueId, taskId: issueId, taskKey: issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
        } },
      }).returning({ id: agentWakeupRequests.id });
      released[commentId] = { wakeId: wake!.id, at: now.toISOString() };
      done.push(commentId);
      await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake!.id });
    }
    for (const ack of acknowledgements) {
      if (released[ack.commentId] || !ack.queueId || !ack.acknowledgedAt || Number.isNaN(ack.acknowledgedAt.getTime())) continue;
      if (replyReceipts.some(ids => Array.isArray(ids) && ids.includes(ack.commentId))) continue;
      const [message] = await tx.select({ id: issueComments.id, issueId: issueComments.issueId }).from(issueComments)
        .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId), eq(issues.conversationAgentId, run.agentId)))
        .where(and(
        eq(issueComments.id, ack.commentId), eq(issueComments.companyId, input.companyId), isNull(issueComments.deletedAt),
        sql`${issueComments.authorUserId} is not null`, isNull(issueComments.authorAgentId)));
      if (!message) continue;
      const covered = await tx.execute(sql`select ${steeredReplyCoversSql({ companyId: sql`${input.companyId}::uuid`, issueId: sql`${message.issueId}::uuid`, runId: sql`${run.id}::uuid`,
        agentId: sql`${run.agentId}::uuid`, commentId: sql`${ack.commentId}::text`, ackAt: sql`${ack.acknowledgedAt.toISOString()}::timestamptz` })} as covered`);
      if (covered[0]?.covered === true) continue;
      // The run's own card was asked after the model read this message, and the person has answered it: the card took the
      // message up, and its answer is the reply (as for a first-turn join, queued-comment-delivery.ts firstTurnJoinAnsweredSql).
      // Sent again, it would be done twice. Only the run's own typed records count:
      // - the model read the message before it asked: the message's entry into the turn (its userMessage item, keyed to its
      //   acknowledgement) has a lower event seq than the tool call that made the card (named by the card's receipt);
      // - the card is answered: an open card can still be dismissed, cancelled or expire unanswered, and nothing would then
      //   bring the message back, so it is given back as before.
      // A card with no recorded tool call (made before calls were recorded, or by another path) takes up nothing.
      const cards = ack.turnId ? await tx.select({ id: issueThreadInteractions.id, idempotencyKey: issueThreadInteractions.idempotencyKey })
        .from(issueThreadInteractions).where(and(
          eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, message.issueId), eq(issueThreadInteractions.sourceRunId, run.id),
          eq(issueThreadInteractions.createdByAgentId, run.agentId), eq(issueThreadInteractions.sourceCommentId, ack.commentId),
          isNull(issueThreadInteractions.dismissedAt),
          sql`((${issueThreadInteractions.kind} = 'ask_user_questions' and ${issueThreadInteractions.status} = 'answered')
            or (${issueThreadInteractions.kind} in ('request_confirmation', 'request_checkbox_confirmation')
              and ${issueThreadInteractions.status} in ('accepted', 'rejected')))`)) : [];
      const toolReceipts = record(result.semanticToolReceipts);
      let takenByCard = false;
      for (const card of cards) {
        const receipt = record(card.idempotencyKey ? toolReceipts[card.idempotencyKey] : undefined);
        const callId = receipt.operationId === "request_human_input" && record(record(receipt.result).interaction).id === card.id
          && typeof receipt.callId === "string" && receipt.callId.length > 0 ? receipt.callId : null;
        if (!callId) continue;
        const readFirst = await tx.execute(sql`select 1 as read_first from heartbeat_run_events entered
          join heartbeat_run_events asked on asked.company_id = entered.company_id and asked.run_id = entered.run_id
          where entered.company_id = ${input.companyId} and entered.run_id = ${run.id} and entered.event_type = 'item.started'
            and entered.payload#>>'{prpEvent,payload,kind}' = 'userMessage'
            and entered.payload#>>'{prpEvent,itemId}' = ${`${ack.turnId}:input:${ack.commentId}`}
            and asked.event_type = 'item.started' and asked.payload#>>'{prpEvent,itemId}' = ${callId}
            and asked.payload#>>'{prpEvent,payload,kind}' = 'dynamicToolCall'
            and entered.seq < asked.seq
          limit 1`);
        if (readFirst.length > 0) { takenByCard = true; break; }
      }
      if (takenByCard) continue;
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
      await notifyDeferredExecutionWork(tx, { companyId: input.companyId, requestId: wake.id });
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
