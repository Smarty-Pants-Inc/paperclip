import { and, asc, eq, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { unreadSteeredMessageIds } from "../../vendor/paperclip-runner/index.js";
import { heldAndNotSettled } from "../question-response-delivery.js";
import { queuedInteractionSteeringBody } from "../queued-interaction-response.js";
import { filterRunMessageInteractionDelivery } from "../agent-interaction-delivery.js";
import { providerInputRedactor } from "../provider-input-redaction.js";
import { queuedFileLines, queuedMessageFiles } from "./first-turn-queued-input.js";

const kind = sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind'`;

/**
 * Steered messages a restart lost before the model read them, oldest first.
 * The run log is the durable record of both facts: the provider's steering
 * acknowledgement and the userMessage item or completed turn that shows the
 * model read it. Only events the native transport validated count.
 * One with files is prepared as it was the first time (queued-comment-steering.ts, steerableCopy), so that its files come along.
 */
export async function readUnreadSteeredMessages(
  db: Db,
  input: { companyId: string; runId: string; issueId: string },
): Promise<Array<{ id: string; text: string }>> {
  const rows = await db
    .select({
      eventType: heartbeatRunEvents.eventType,
      turnId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId'`,
      itemId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'itemId'`,
      kind,
    })
    .from(heartbeatRunEvents)
    .where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId),
      isNotNull(heartbeatRunEvents.sourceEventId),
      or(
        eq(heartbeatRunEvents.eventType, "turn.completed"),
        and(eq(heartbeatRunEvents.eventType, "item.completed"), sql`${kind} = 'steering_acknowledgement'`),
        and(eq(heartbeatRunEvents.eventType, "item.started"), sql`${kind} = 'userMessage'`),
      ),
    ))
    .orderBy(asc(heartbeatRunEvents.seq));
  const ids = unreadSteeredMessageIds(rows);
  if (ids.length === 0) return [];
  const uuids = ids.filter((id) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id));
  if (uuids.length === 0) return [];
  const allowedIds = await filterRunMessageInteractionDelivery(db, { ...input, commentIds: uuids });
  const texts = new Map<string, string>();
  const comments = await db
    .select({ id: issueComments.id, body: issueComments.body })
    .from(issueComments)
    .where(and(
      eq(issueComments.companyId, input.companyId),
      eq(issueComments.issueId, input.issueId),
      inArray(issueComments.id, uuids), isNull(issueComments.deletedAt),
    ));
  for (const comment of comments) texts.set(comment.id, comment.body);
  const remaining = uuids.filter((id) => !texts.has(id));
  if (remaining.length > 0) {
    // A steered interaction response uses the interaction id.
    const interactions = await db
      .select()
      .from(issueThreadInteractions)
      .where(and(
        eq(issueThreadInteractions.companyId, input.companyId),
        eq(issueThreadInteractions.issueId, input.issueId),
        inArray(issueThreadInteractions.id, remaining), sql`not ${heldAndNotSettled}`,
      ));
    for (const interaction of interactions) texts.set(interaction.id, queuedInteractionSteeringBody(interaction));
  }
  const messages = ids.flatMap((id) => {
    if (!allowedIds.has(id)) return [];
    const text = texts.get(id);
    return text === undefined ? [] : [{ id, text }];
  });
  if (messages.length === 0) return [];
  const files = await queuedMessageFiles(db, { ...input, commentIds: uuids });
  if (files.size === 0) return messages;
  // A restart continuation carries bare text, not an attributed chat input. Its answer cannot retire a
  // chat steer. Leave the file message and subsequent messages with their own acknowledged wakes rather
  // than working on them here AND when releaseUncoveredSteeredWakes hands them back at this run's end.
  const ack = sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(${issueComments.id}::text)`;
  const owned = await db.select({ id: issueComments.id }).from(issueComments)
    .innerJoin(issues, eq(issues.id, issueComments.issueId))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, issues.conversationAgentId)))
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, heartbeatRuns.agentId),
      sql`${agentWakeupRequests.id}::text = ${ack}->>'queueId'`, sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      inArray(agentWakeupRequests.status, ["cancelled", "deferred_issue_execution"])))
    .where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, uuids),
      isNotNull(issueComments.authorUserId), isNull(issueComments.authorAgentId), isNull(issueComments.deletedAt),
      sql`${ack}->>'status' = 'acknowledged' and ${ack}->>'acknowledgedAt' is not null`));
  const waiting = new Set(owned.map(row => row.id));
  const firstWaitingFile = messages.findIndex(({ id }) => files.has(id) && waiting.has(id));
  const replay = firstWaitingFile < 0 ? messages : messages.filter(({ id }, i) => i < firstWaitingFile || !waiting.has(id));
  if (!replay.length) return [];
  const mask = await providerInputRedactor(db, input).catch(() => null);
  return replay.map(({ id, text }) => {
    if (!files.has(id)) return { id, text };
    try {
      const copy = mask?.({ text, files: files.get(id) });
      if (copy) return { id, text: [copy.text, ...queuedFileLines(copy.files)].join("\n\n") };
    } catch { /* It can't be prepared. */ }
    return { id, text: `[Paperclip note: a message from the person can't be shown here. Read it with your Paperclip tools before you go on, id ${id}.]` };
  });
}
