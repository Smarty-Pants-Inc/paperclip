import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, issueComments, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { readCompletedAssistantMessageCandidate, resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";
import { RUN_CONTENT_DELETED_MARKER } from "../tool-access/connections/run-session-reset.js";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const isCommentId = (id: unknown): id is string => typeof id === "string" && UUID.test(id);

type NativeItemRow = Pick<typeof heartbeatRunEvents.$inferSelect, "seq" | "sourceEventId" | "protocolSchemaVersion" | "payload">;

/** Live presentation and committed recovery must validate the same Stop, under the run lock. */
export function hasPiStopForTurn(result: Record<string, unknown> | null, turnId: string) {
  const stop = parseObject(result?.personStop);
  const interrupt = parseObject(stop.interrupt);
  const present = (value: unknown) => typeof value === "string" && value.trim().length > 0;
  return result?.startupCancellation == null && result?.[RUN_CONTENT_DELETED_MARKER] == null &&
    present(stop.requestedAt) &&
    // The single-process route has only the press mark; the emitted marker
    // proves the interrupt landed. Where an attempt is recorded, bind its turn too.
    (stop.interrupt == null || (interrupt.turnId === turnId &&
      (interrupt.state === "acknowledged" || (interrupt.state === "pending" && present(interrupt.dispatchedAt)))));
}

export function acknowledgedSteering(resultJson: unknown) {
  return Object.entries(parseObject(parseObject(resultJson).queuedSteeringAcknowledgements)).flatMap(([id, value]) => {
    const ack = parseObject(value);
    return isCommentId(id) && ack.status === "acknowledged" && typeof ack.turnId === "string" &&
      typeof ack.afterEventSeq === "number" && Number.isSafeInteger(ack.afterEventSeq)
      ? [{ id, turnId: ack.turnId, seq: ack.afterEventSeq, combinedOpeningId: isCommentId(ack.combinedOpeningId) ? ack.combinedOpeningId : null }] : [];
  });
}

/** Resolve exact inputs for the committed turn, while the finalizer holds the chat and run locks. */
export async function readSteeredChatReplies(tx: Db, input: {
  companyId: string;
  issueId: string;
  agentId: string;
  userId: string;
  boundaryId: string | null;
  runId: string;
  sessionId: string;
  turnId: string;
  contextSnapshot: unknown;
  resultJson: unknown;
  terminalSourceEventId: string;
  piPersonStop?: boolean;
  finals: NativeItemRow[];
  proposedItemIds: ReadonlySet<string>;
  responseInput: Parameters<typeof resolveHeartbeatRunResponse>[0];
}) {
  const context = parseObject(input.contextSnapshot);
  if (parseObject(input.resultJson)[RUN_CONTENT_DELETED_MARKER] != null ||
    (Array.isArray(context.chatCompletionDeliveryIds) && context.chatCompletionDeliveryIds.length > 0)) return null;
  const acks = acknowledgedSteering(input.resultJson).filter(ack => ack.turnId === input.turnId);
  if (acks.length === 0 || input.finals.length < 2) return null;
  const openIds = [...new Set([
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []), context.wakeCommentId,
    ...(readFirstTurnQueuedInputReceipt({ id: input.runId, contextSnapshot: context })?.commentIds ?? []),
  ].filter(isCommentId))];
  const eventScope = and(eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
    eq(heartbeatRunEvents.agentId, input.agentId),
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,runId}' = ${input.runId}`,
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,normalizedSessionId}' = ${input.sessionId}`);
  const item = (row: NativeItemRow) => {
    const prp = parseObject(parseObject(row.payload).prpEvent);
    const payload = parseObject(prp.payload);
    const version = row.protocolSchemaVersion;
    return row.sourceEventId && (version === 1 || version === 2 || version === 3) &&
      prp.sourceEventId === row.sourceEventId && prp.schemaVersion === version && prp.schema === `paperclip.prp.event.v${version}` &&
      prp.runId === input.runId && prp.normalizedSessionId === input.sessionId && prp.turnId === input.turnId &&
      prp.sourceKind === "runner" && prp.eventType === "item.completed" && typeof prp.itemId === "string" &&
      parseObject(payload.item).id === prp.itemId ? { prp, payload, id: prp.itemId } : null;
  };
  const rows = await tx.select({ seq: heartbeatRunEvents.seq, sourceEventId: heartbeatRunEvents.sourceEventId,
    protocolSchemaVersion: heartbeatRunEvents.protocolSchemaVersion, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(eventScope, eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${input.turnId}`,
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'userMessage'`));
  const firstInput = `${input.turnId}:input:opening`;
  const applied = new Map<string, number>();
  let nextInputSeq = Infinity;
  for (const row of rows) {
    const event = item(row);
    if (event?.id === firstInput) continue;
    nextInputSeq = Math.min(nextInputSeq, row.seq);
    const ack = acks.find(({ id }) => event?.id === `${input.turnId}:input:${id}`);
    if (ack && ack.seq <= row.seq) applied.set(ack.id, row.seq);
  }
  // A Stop can cut the next message off before it enters, after the opening was answered.
  if (!applied.size && !input.piPersonStop) return null;
  const [firstTurn] = await tx.select({ id: sql<string>`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'` })
    .from(heartbeatRunEvents).where(and(eventScope, eq(heartbeatRunEvents.eventType, "turn.started")))
    .orderBy(asc(heartbeatRunEvents.seq)).limit(1);
  const ids = [...new Set([...openIds, ...applied.keys()])];
  const people = await tx.select({ id: issueComments.id, deletedAt: issueComments.deletedAt }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId), inArray(issueComments.id, ids),
    eq(issueComments.authorUserId, input.userId), isNull(issueComments.authorAgentId), isNull(issueComments.derivedAuthorAgentId),
    isNull(issueComments.createdByRunId),
    sql`coalesce(${issueComments.authorType}, 'user') = 'user'`,
    // A reset can leave older chat comments present, but they are not input to this generation.
    input.boundaryId ? sql`(${issueComments.createdAt}, ${issueComments.id}) > (select boundary.created_at, boundary.id
      from issue_comments boundary where boundary.company_id = ${input.companyId} and boundary.issue_id = ${input.issueId}
      and boundary.id = ${input.boundaryId})` : undefined,
  )).for("share");
  const person = new Set(people.filter(({ deletedAt }) => !deletedAt).map(({ id }) => id));
  // The opening messages that still stand: one the person has deleted neither earns nor blocks the credit.
  const deleted = new Set(people.filter(({ deletedAt }) => deletedAt).map(({ id }) => id));
  const standing = openIds.filter(id => !deleted.has(id));
  const personOpened = standing.length > 0 && standing.every(id => person.has(id));
  const replies = [];
  const seen = new Set<string>();
  let answeredSteer = false, openingAnswered = false;
  /** The messages the last block that named steered messages answered: a later block with an empty list continues it (the driver drains its list per block). */
  let continuing: string[] | null = null;
  for (const row of [...input.finals].sort((a, b) => a.seq - b.seq)) {
    const event = item(row);
    if (event?.payload.kind !== "agentMessage" || event.payload.channel !== "final") continue;
    const final = readCompletedAssistantMessageCandidate({ seq: row.seq, prpEvent: event.prp, proposedItemIds: input.proposedItemIds,
      nativeSource: { runId: input.runId, sourceEventId: row.sourceEventId, protocolSchemaVersion: row.protocolSchemaVersion } });
    if (!final?.replyKey || !final.sourceEventId) continue;
    if (final.bounded || seen.has(final.replyKey)) return null;
    seen.add(final.replyKey);
    const resolved = resolveHeartbeatRunResponse({ ...input.responseInput, existingComment: null, finalAgentMessage: final });
    if (!resolved.text || resolved.decision.chosenSource !== "final_agent_message" ||
      resolved.decision.sourceEventId !== final.sourceEventId) continue;
    const answers = event.payload.answers;
    // Pi ends a stopped turn with its marker or the open block plus the marker.
    // Only finished blocks have an answers array (even when empty). Save the
    // terminal item last, as the presentation decision, never as an answer.
    if (final.stopMarker || (answers === undefined && final.text.endsWith("\n\nStopped."))) {
      if (!input.piPersonStop || final.sourceEventId !== input.terminalSourceEventId || !replies.length) return null;
      return [...replies, { key: final.replyKey, sourceEventId: final.sourceEventId, text: resolved.text, questionCommentIds: [] }];
    }
    if (!Array.isArray(answers)) return null;
    let questionCommentIds: string[];
    if (answers.length) {
      if (!answers.every(id => isCommentId(id) && person.has(id) && (applied.get(id) ?? Infinity) < row.seq)) return null;
      // A steer whose delivered copy asked for one answer with the turn's opening (combinedOpeningId) shares the first
      // final that names it with every opening message, as in steered-reply-coverage.ts.
      const opening: string[] = !openingAnswered && personOpened && firstTurn?.id === input.turnId && acks.some(ack =>
        answers.includes(ack.id) && ack.combinedOpeningId !== null && ack.combinedOpeningId === context.wakeCommentId) ? standing : [];
      questionCommentIds = [...new Set([...opening, ...answers as string[]])];
      openingAnswered ||= opening.length > 0;
      answeredSteer = true;
      continuing = questionCommentIds;
    } else if (continuing) {
      // The tail of the answer to the steered messages: its own block, presented with them, never a separate answer.
      questionCommentIds = continuing;
    } else {
      // ACK can precede the opening answer. The actual user item, not the ACK, changes attribution.
      if (firstTurn?.id !== input.turnId || !personOpened || row.seq >= nextInputSeq) return null;
      questionCommentIds = standing;
      openingAnswered = true;
    }
    replies.push({ key: final.replyKey, sourceEventId: final.sourceEventId, text: resolved.text, questionCommentIds });
  }
  return answeredSteer && replies.length >= 2 && replies.at(-1)?.sourceEventId === input.terminalSourceEventId ? replies : null;
}
