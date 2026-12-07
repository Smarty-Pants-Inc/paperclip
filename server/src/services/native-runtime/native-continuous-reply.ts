import { and, asc, eq, inArray, lt, sql } from "drizzle-orm";
import { logger } from "../../middleware/logger.js";
import { drainContinuousPersonMessages } from "./native-continuous-drain.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { queuedInteractionId } from "../queued-interaction-response.js";
  let steerableFinal = false;
  const published = await input.db.transaction(async transaction => {
    steerableFinal = row.run.status === "running" && !input.recoverTerminal;
    if (replies[input.event.itemId!]) return true;
    const sealed = readFirstTurnQueuedInputReceipt(row.run);
    const sealedIds = [...(sealed?.commentIds ?? []), ...(sealed?.interactionIds ?? [])];
    // These IDs name the submitted user message for the whole run, even if
    // earlier finals answered nothing (or answered another input). Reply count
    // only gates the legacy implicit fallback, never this explicit alias.
    const submittedInputIds = [
    ].filter((id): id is string => typeof id === "string");
    const firstInputIds = Object.keys(replies).length === 0
      ? [...submittedInputIds, ...sealedIds].filter(id => !answered.has(id)) : [];
        ? [...answers.filter((id): id is string => typeof id === "string" && !answered.has(id)),
          ...(answers.some(id => submittedInputIds.includes(id)) ? sealedIds.filter(id => !answered.has(id)) : [])]
    // Only the first final owns this run's frozen completion input. Later
    // steered completions require the final's explicit delivery-id attribution.
    if (Object.keys(replies).length === 0 && Array.isArray(row.run.contextSnapshot?.chatCompletionDeliveryIds) && row.run.contextSnapshot.chatCompletionDeliveryIds.length)
      await acknowledgeChatCompletionReply(tx, runId, comment.id,
        row.run.contextSnapshot.chatCompletionDeliveryIds.filter((id): id is string => typeof id === "string"));
    if (explicitAnswers && answers.length)
      await acknowledgeChatCompletionReply(tx, runId, comment.id, answers.filter((id): id is string => typeof id === "string"));
    // Reply attribution and queue settlement commit together. A claim alone is
    // not consumption: before this final, failed starts still owe every answer.
    if (sealed?.wakeupRequestIds.length) {
      const wakes = await tx.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
        inArray(agentWakeupRequests.id, sealed.wakeupRequestIds), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      )).for("update");
      const consumed = new Set(questionCommentIds), now = new Date();
      for (const wake of wakes) {
        const interactionId = queuedInteractionId(wake.payload);
        const ids = queuedCommentIdsFromWakePayload(wake.payload);
        const remaining = ids.filter(id => !consumed.has(id));
        if (interactionId ? !sealed.interactionIds?.includes(interactionId) || !consumed.has(interactionId)
          : remaining.length === ids.length) continue;
        await tx.update(agentWakeupRequests).set({ ...(remaining.length
          ? { payload: withQueuedCommentIdsInWakePayload(wake.payload, remaining) }
          : { status: "cancelled", finishedAt: now }), updatedAt: now }).where(eq(agentWakeupRequests.id, wake.id));
      }
    }
    return true;
  // Never steer inside the publication transaction: it owns the ISSUE row,
  // while steering must persist run events before taking its own ACK locks.
  if (steerableFinal) {
    try { await drainContinuousPersonMessages(input.db, { companyId, issueId, runId, agentId }); }
    catch (error) {
      // A competing queue mutation, Stop, or uncertain ACK leaves the durable
      // wake intact for replay/the ordinary end-of-run release path.
      logger.warn({ error, companyId, issueId, runId }, "held-run person-message drain deferred");
    }
  }
  // The executor may mark this run idle and request a reset close only after
  // publication commits and the deferred person-message drain finishes.
  return published;
