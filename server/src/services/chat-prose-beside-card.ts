import { and, desc, eq, inArray } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { readCompletedAssistantMessageCandidate, type CompletedFinalAgentMessageCandidate } from "./heartbeat-run-summary.js";

/**
 * The deployment setting that makes a person's chat read the model's final prose as the reply even when the run owns a pending card or ends yielded with its turn unfinished (the
 * card stays the action). Off by default: unset, the upstream rule holds (a run's own card owns the response). A deployment turns it on by setting
 * PAPERCLIP_CHAT_PROSE_BESIDE_CARD=1 in the server's environment. It is read at each call, so tests and operators need no restart-time wiring.
 */
export const CHAT_PROSE_BESIDE_CARD_ENV = "PAPERCLIP_CHAT_PROSE_BESIDE_CARD";

/** The reason code of a reply chosen from the commentary a turn wrote before it was parked at its own card. */
export const COMMENTARY_BEFORE_OWN_CARD = "commentary_before_own_card";

/**
 * The client request key of the comment that carries the prose written before a card. It marks the comment as DISPLAY ONLY: the person reads it beside the card, but it never answers
 * anything. Every reader that decides whether a person's message was answered (the owed-input rule, the steered-wake release, the conversation's settlement of a message that arrived
 * during the turn) skips a comment with this prefix, so the words of a turn that was cut at its card never retire a question or a steered message the turn did not answer. The key is
 * also what makes the comment once per run and turn.
 */
export const PROSE_BESIDE_CARD_REPLY_KEY_PREFIX = "native-prose-before-card:";
export const proseBesideCardReplyKey = (runId: string, turnId: string) => `${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX}${runId}:${turnId}`;

/** The comment ids of the person's messages the provider acknowledged into the run, with the turn each entered. */
export function acknowledgedSteersOf(resultJson: unknown): Array<{ commentId: string; turnId: string | null }> {
  const acks = (resultJson && typeof resultJson === "object" ? (resultJson as Record<string, unknown>).queuedSteeringAcknowledgements : null);
  if (!acks || typeof acks !== "object" || Array.isArray(acks)) return [];
  return Object.entries(acks as Record<string, unknown>).flatMap(([commentId, value]) => {
    const ack = value && typeof value === "object" ? value as Record<string, unknown> : {};
    return ack.status === "acknowledged" ? [{ commentId, turnId: typeof ack.turnId === "string" ? ack.turnId : null }] : [];
  });
}

/**
 * A decision for display-only prose names no comment and owes none (commentId null, commentAction "none", as for a card-only turn): the words are no reply, so nothing may read the
 * decision as the run's answer, and the presentation drain (which keeps a native run's response pending while its decision says "create" with no comment) sees nothing left to post.
 */
export function displayOnlyDecision<T extends { commentId?: unknown; commentAction?: unknown }>(decision: T): T {
  return { ...decision, commentId: null, commentAction: "none" };
}

export function chatProseBesideCardEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const value = env[CHAT_PROSE_BESIDE_CARD_ENV]?.trim().toLowerCase();
  return value === "1" || value === "true" || value === "on";
}

/**
 * The prose a chat turn wrote BEFORE it was parked at its own card.
 *
 * A Pi chat turn that makes its own question card is cut at the card (the server parks it on the durable interaction a moment later), so it never reaches a final message: the text
 * the model wrote first is a run of "commentary" items (channel progress), and the turn's result is the server's own wait (yielded). With the setting on, those commentary items that
 * follow the person's last message in the turn are the reply, and they are read as one message, in order.
 *
 * Prose the model would have written AFTER the card does not exist in this turn: the turn is parked at the card. The answer to the card wakes the chat, and that next turn carries on.
 * The fixed card-wait line ("Waiting for you: ...", chat-card-wait-notice.ts) stays as it is: it posts only when the run's agent wrote no reply after the person's message, and
 * rechecks that under the issue lock. This prose is such a reply, so with prose posted the line stays silent (the person already has the words and the card), and a turn that wrote
 * none still gets the line. Nothing here posts or suppresses it.
 * A turn that did reach a final message is not read here; its final is the reply, as before. The text is masked where every reply is (the resolver); this only chooses it.
 */
export async function findCommentaryBeforeOwnCard(
  db: Pick<Db, "select">,
  input: { companyId: string; runId: string; turnId?: string | null; acknowledgedSteers?: ReadonlyArray<{ commentId: string; turnId: string | null }> },
): Promise<(CompletedFinalAgentMessageCandidate & { reasonCode: string }) | null> {
  const rows = await db.select({ seq: heartbeatRunEvents.seq, eventType: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId),
      inArray(heartbeatRunEvents.eventType, ["item.started", "item.completed"]),
    )).orderBy(desc(heartbeatRunEvents.seq)).limit(200);
  return selectCommentaryBeforeOwnCard(rows, input);
}

export function selectCommentaryBeforeOwnCard(
  rowsNewestFirst: ReadonlyArray<{ seq: number; eventType: string; payload: unknown }>,
  input: { runId: string; turnId?: string | null; acknowledgedSteers?: ReadonlyArray<{ commentId: string; turnId: string | null }> },
): (CompletedFinalAgentMessageCandidate & { reasonCode: string }) | null {
  const asRecord = (value: unknown): Record<string, unknown> =>
    value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  const turnOf = (row: { payload: unknown }) => {
    const turnId = asRecord(asRecord(row.payload).prpEvent).turnId;
    return typeof turnId === "string" ? turnId : null;
  };
  const turnId = input.turnId ?? rowsNewestFirst.map(turnOf).find((id) => id !== null) ?? null;
  if (!turnId) return null;
  const parts: CompletedFinalAgentMessageCandidate[] = [];
  // The input items the turn recorded for the person's messages, by the item id the provider gives them ("<turn>:input:<comment id>").
  const inputItemSeq = new Map<string, number>();
  for (const row of rowsNewestFirst) {
    const prpEvent = asRecord(asRecord(row.payload).prpEvent);
    if (prpEvent.turnId === turnId && asRecord(prpEvent.payload).kind === "userMessage" && typeof prpEvent.itemId === "string") {
      inputItemSeq.set(prpEvent.itemId, Math.min(row.seq, inputItemSeq.get(prpEvent.itemId) ?? row.seq));
    }
  }
  for (const row of rowsNewestFirst) {
    const prpEvent = asRecord(asRecord(row.payload).prpEvent);
    if (prpEvent.turnId !== turnId) continue;
    const payload = asRecord(prpEvent.payload);
    // The person's last message in the turn starts the prose that answers it.
    if (payload.kind === "userMessage") break;
    if (row.eventType !== "item.completed") continue;
    if (payload.kind !== "agentMessage") continue;
    // A final in the turn is the reply itself (the caller reads it); this is only for a turn that never reached one.
    if (payload.channel === "final" || payload.channel === "unknown") return null;
    if (payload.channel !== "progress" || payload.providerPhase !== "commentary") continue;
    // Read as a final would be (text, bounded preview), nothing else changes.
    const candidate = readCompletedAssistantMessageCandidate({
      seq: row.seq, prpEvent: { ...prpEvent, payload: { ...payload, channel: "final" } },
    });
    if (candidate) parts.unshift(candidate);
  }
  const last = parts[parts.length - 1];
  if (!last) return null;
  // A message of the person that the provider acknowledged into this turn must have reached the model as an input item BEFORE this prose. One that did not (it was acknowledged while the
  // card's tool call was running, and the turn was cut before the model read it) was not answered by words written without it: no prose is chosen, and that message keeps its wake.
  for (const ack of input.acknowledgedSteers ?? []) {
    if (ack.turnId !== turnId) continue;
    const seq = inputItemSeq.get(`${turnId}:input:${ack.commentId}`);
    if (seq === undefined || seq > parts[0]!.seq) return null;
  }
  return {
    seq: last.seq,
    text: parts.map((part) => part.text).join("\n\n"),
    sourceEventId: last.sourceEventId,
    channel: "final",
    replyKey: proseBesideCardReplyKey(input.runId, turnId),
    ...(parts.some((part) => part.bounded) ? { bounded: true } : {}),
    reasonCode: COMMENTARY_BEFORE_OWN_CARD,
  };
}
