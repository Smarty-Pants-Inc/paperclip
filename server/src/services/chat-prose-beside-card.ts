import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, issueThreadInteractions, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import {
  readCompletedAssistantMessageCandidate,
  type CompletedFinalAgentMessageCandidate,
  type RunPresentationDecision,
} from "./heartbeat-run-summary.js";

/** On: every final beside an own card is posted. Off by default for a final written before the card; a final after it is always the answer. */
export const CHAT_PROSE_BESIDE_CARD_ENV = "PAPERCLIP_CHAT_PROSE_BESIDE_CARD";

export function chatProseBesideCardEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const value = env[CHAT_PROSE_BESIDE_CARD_ENV]?.trim().toLowerCase();
  return value === "1" || value === "true" || value === "on";
}

/** What the agent wrote before a card that stopped its turn is posted, unless the deployment says no: nothing else shows it. */
export function chatCommentaryBeforeCardEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return env[CHAT_PROSE_BESIDE_CARD_ENV] === undefined || chatProseBesideCardEnabled(env);
}

/** Whether a card this run put up still waits: also the kinds that have no provider prompt (a checkbox confirmation, verdicts, suggested tasks). */
export async function runHasOwnWaitingCard(db: Pick<Db, "select">, input: { companyId: string; issueId: string; runId: string }) {
  const [card] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, issueThreadInteractions.sourceRunId), eq(heartbeatRuns.companyId, issueThreadInteractions.companyId),
      eq(heartbeatRuns.agentId, issueThreadInteractions.createdByAgentId)))
    .where(and(eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.sourceRunId, input.runId), eq(issueThreadInteractions.status, "pending"),
      inArray(issueThreadInteractions.kind, ["ask_user_questions", "request_confirmation", "request_checkbox_confirmation", "request_item_verdicts", "suggest_tasks"]),
      sql`coalesce(${issueThreadInteractions.payload}->'target'->>'key', '') <> 'native_completion_review'`)).limit(1);
  return Boolean(card);
}

export const COMMENTARY_BEFORE_OWN_CARD = "commentary_before_own_card";
// Readers that need proof of an answer or a delivered report exclude this request key.
export const PROSE_BESIDE_CARD_REPLY_KEY_PREFIX = "native-prose-before-card:";

/** No answer receipt and no outstanding write for the presentation drain. */
export function displayOnlyDecision(decision: RunPresentationDecision): RunPresentationDecision {
  return { ...decision, commentId: null, commentAction: "none" };
}

/**
 * Pi parks the turn at its own card. There is no prose after the card in this turn;
 * the answer wakes a new turn. If there was no final, show the completed commentary
 * after the last input as one comment. The fixed card-wait notice stays silent when
 * the person can already see this text, but the text answers no input.
 */
export async function findCommentaryBeforeOwnCard(
  db: Pick<Db, "select">,
  input: { companyId: string; runId: string; agentId: string; sessionId: string; turnId?: string; resultJson: unknown },
): Promise<(CompletedFinalAgentMessageCandidate & { reasonCode: string }) | null> {
  const rows = await db.select({ seq: heartbeatRunEvents.seq, eventType: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
      eq(heartbeatRunEvents.agentId, input.agentId),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,runId}' = ${input.runId}`,
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,normalizedSessionId}' = ${input.sessionId}`,
      inArray(heartbeatRunEvents.eventType, ["item.started", "item.completed"]),
    )).orderBy(desc(heartbeatRunEvents.seq)).limit(200);

  // Recovery knows the accepted turn. Live completion uses the last turn in this run.
  const items = rows.map(row => ({ ...row, event: parseObject(parseObject(row.payload).prpEvent) }));
  const turnId = input.turnId ?? items.find(({ event }) => typeof event.turnId === "string")?.event.turnId;
  if (typeof turnId !== "string" || !turnId) return null;
  const inputs = new Set<string>();
  const parts: CompletedFinalAgentMessageCandidate[] = [];
  for (const { event, eventType, seq } of items.reverse()) {
    if (event.turnId !== turnId) continue;
    const payload = parseObject(event.payload);
    if (payload.kind === "userMessage") {
      parts.length = 0;
      if (typeof event.itemId === "string") inputs.add(event.itemId);
      continue;
    }
    if (eventType !== "item.completed" || payload.kind !== "agentMessage") continue;
    if (payload.channel === "final" || payload.channel === "unknown") return null;
    if (payload.channel !== "progress" || payload.providerPhase !== "commentary") continue;
    // Reuse the final reader's text and preview checks without changing the stored event.
    const candidate = readCompletedAssistantMessageCandidate({
      seq, prpEvent: { ...event, payload: { ...payload, channel: "final" } },
    });
    if (candidate) parts.push(candidate);
  }
  const last = parts.at(-1);
  if (!last) return null;
  // An ACK can arrive during the card tool call without the input ever reaching
  // the model. In that case do not display words written before that message.
  const acknowledgements = parseObject(parseObject(input.resultJson).queuedSteeringAcknowledgements);
  for (const [id, value] of Object.entries(acknowledgements)) {
    const ack = parseObject(value);
    if (ack.status === "acknowledged" && ack.turnId === turnId && !inputs.has(`${turnId}:input:${id}`)) return null;
  }
  return {
    seq: last.seq,
    text: parts.map(part => part.text).join("\n\n"),
    sourceEventId: last.sourceEventId,
    channel: "final",
    replyKey: `${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX}${input.runId}:${turnId}`,
    ...(parts.some(part => part.bounded) ? { bounded: true } : {}),
    reasonCode: COMMENTARY_BEFORE_OWN_CARD,
  };
}
