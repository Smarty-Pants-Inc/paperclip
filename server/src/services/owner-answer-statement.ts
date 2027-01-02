import { and, eq, isNull, ne, sql } from "drizzle-orm";
import { issueComments, issueThreadInteractions, ownerAnswerStatements, type Db } from "@paperclipai/db";
import type { ItemTouch } from "@paperclipai/shared";
import { itemStoodBefore, type ItemForPerson } from "./item-present-form.js";
import { credentialMayAnswer } from "./message-credential.js";
import { knownTouches, touchesToSave } from "./item-mark.js";
import { itemNeedsTheirWords, type ItemNeedsWords } from "./reserved-items.js";

/**
 * What a person's own primary agent has to say with an answer for that person, and what the server keeps of it. The last part
 * of the check in owner-primary-agent-answers.ts, so it runs before the write and again under the item's lock.
 *
 * With every answer, a No too, the agent states what it touches and gives one sentence of reason. Where the item needs the
 * person's own words (reserved-items.ts), it also names the message in which they stand. The server proves whose message it is
 * and when they wrote it, never that its words are about this item: the agent answers for that, and the person can read it later.
 */
export type OwnerAnswerStatement = { touches: ItemTouch[] | null; touchesReason: string | null; citedMessageId: string | null };

/** What the caller sent. The routes' schemas have checked its form. */
export function ownerAnswerStatement(body: unknown): OwnerAnswerStatement {
  const { touches, touchesReason, citedMessageId } = (body ?? {}) as Partial<OwnerAnswerStatement>;
  return { touches: touchesToSave(touches), touchesReason: touchesReason?.trim() || null, citedMessageId: citedMessageId?.toLowerCase() ?? null };
}

/** A statement that was enough, with the mark it was held against: what the answer's own transaction saves. */
export type CheckedOwnerStatement = { askerTouches: ItemTouch[] | null; touches: ItemTouch[]; reason: string; citedMessageId: string | null };

export type OwnerAnswerStatementCode = "connection_his_own" | "touches_required" | "own_words_required" | "cited_message_refused";

const TOUCHES_REQUIRED = "Say what this answer touches, also when you say no. Send touches: a list of money, words_leaving_the_org, "
  + "access and deleting, or none_of_these alone. Send touchesReason too: one sentence that says why. Whoever can open this item reads "
  + "that sentence, so do not quote the person's message in it.";
const CONNECTION_HIS_OWN = "This card is about a sign-in or a connection of the person's, so it waits for them. Leave it to them.";
const CITED_MESSAGE_REFUSED = "citedMessageId has to name a message that this turn began with, written by the person themselves in this "
  + "chat after this item came up or last changed. If there is none, leave the item to them.";

const VALUE_WORDS: Record<Exclude<ItemTouch, "none_of_these">, string> = {
  money: "money", words_leaving_the_org: "words that leave the organization", access: "access", deleting: "deleting",
};

function ownWordsRequired(why: Extract<ItemNeedsWords, { needs: "their_words" }>["why"]) {
  const because = why.kind === "value"
    ? `it is about ${why.values.map((value) => VALUE_WORDS[value as keyof typeof VALUE_WORDS]).join(" and ")}`
    : why.kind === "no_mark" ? "whoever asked did not say what it touches" : "of what it does";
  return `This needs the person's own words, because ${because}. If a message that this turn began with, and that they wrote after `
    + "this came up, already says what they want here, answer that way and send its id as citedMessageId. If not, leave it to them.";
}

/**
 * A card that asks for or hands over a sign-in or a connection waits for the person. Read from the stored row: the
 * validated payload drops `connectionAuthorization`. Tool actions, secret proposals and repository access are governed
 * actions, and a connection intent is not on the first list, so both are refused before this.
 */
async function cardIsAboutAConnection(db: Db, companyId: string, id: string): Promise<boolean> {
  const [row] = await db.select({ payload: issueThreadInteractions.payload, idempotencyKey: issueThreadInteractions.idempotencyKey })
    .from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.companyId, companyId)));
  if (!row) return true;
  const payload = row.payload as unknown as Record<string, unknown>;
  // "Connect your account": both writers use this key (tool-access/oauth/authorization-start.ts, tool-gateway.ts).
  if (payload.connectionAuthorization != null || row.idempotencyKey?.startsWith("connection-authorization:")) return true;
  // Which provider makes a connection (connection-intents.ts) is asked on an ordinary question card.
  const questionSet = payload.questionSet as { questions?: unknown } | null | undefined;
  return [payload.questions, questionSet?.questions].some((questions) => Array.isArray(questions)
    && questions.some((question) => typeof question?.id === "string" && question.id.startsWith("connection-provider:")));
}

/**
 * Whether the message is one that the turn began with (`began`, the set that the check of the person's newest word uses), is the
 * person's own by a sign-in that may answer, still stands, and is later than the item as it is now.
 */
async function citedMessageCounts(db: Db, item: ItemForPerson, chat: { issueId: string; began: readonly string[] }, messageId: string) {
  if (!chat.began.includes(messageId)) return false;
  const [message] = await db.select({ credential: issueComments.senderCredential }).from(issueComments).where(and(
    eq(issueComments.companyId, item.companyId), eq(issueComments.id, messageId), eq(issueComments.issueId, chat.issueId),
    eq(issueComments.authorUserId, item.forUserId), isNull(issueComments.authorAgentId), isNull(issueComments.derivedAuthorAgentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
    sql`(${itemStoodBefore(item, sql`date_trunc('milliseconds', ${issueComments.createdAt})`)})`));
  return Boolean(message) && credentialMayAnswer(message!.credential);
}

/** The checked statement, or why it is not enough. Asked last: every other rule on the item and on the person's newest word comes first. */
export async function checkOwnerAnswerStatement(
  db: Db,
  input: {
    item: ItemForPerson & { itemKind: string; askerTouches: unknown };
    chat: { issueId: string; began: readonly string[] };
    statement: OwnerAnswerStatement;
  },
): Promise<{ ok: true; statement: CheckedOwnerStatement }
  | { ok: false; code: OwnerAnswerStatementCode; message: string; details: Record<string, unknown> }> {
  const { item, statement } = input;
  const no = (code: OwnerAnswerStatementCode, message: string, details: Record<string, unknown> = {}) => ({ ok: false, code, message, details }) as const;
  if (item.source.kind === "card" && await cardIsAboutAConnection(db, item.companyId, item.source.id)) return no("connection_his_own", CONNECTION_HIS_OWN);
  const { touches, touchesReason: reason, citedMessageId } = statement;
  if (!touches || !reason) {
    return no("touches_required", TOUCHES_REQUIRED, { missing: [...(touches ? [] : ["touches"]), ...(reason ? [] : ["touchesReason"])] });
  }
  const { needs, why } = itemNeedsTheirWords({ kind: item.itemKind, askerTouches: item.askerTouches, answererTouches: touches });
  if (needs === "their_words" && !citedMessageId) return no("own_words_required", ownWordsRequired(why), { why });
  // A message that is named is checked, needed or not: the record says that it is the person's.
  if (citedMessageId && !await citedMessageCounts(db, item, input.chat, citedMessageId)) return no("cited_message_refused", CITED_MESSAGE_REFUSED);
  return { ok: true, statement: { askerTouches: knownTouches(item.askerTouches), touches, reason, citedMessageId } };
}

/** Save the statement of one answer, in that answer's own transaction. */
export async function saveOwnerAnswerStatement(
  tx: Db,
  item: { companyId: string } & ({ interactionId: string } | { approvalId: string }),
  answer: { agentId: string; runId: string; forUserId: string; statement: CheckedOwnerStatement },
): Promise<void> {
  const { statement: { citedMessageId, ...said }, ...by } = answer;
  await tx.insert(ownerAnswerStatements).values({ ...item, ...by, ...said, citedCommentId: citedMessageId });
}

/**
 * Take away the sentences that a run wrote, when its content goes with a removed connection. What each answer touched and
 * which message was named stay: they hold no text of the run's.
 */
export async function forgetStatementReasons(tx: Db, companyId: string, runId: string): Promise<boolean> {
  const cleared = await tx.update(ownerAnswerStatements).set({ reason: "" })
    .where(and(eq(ownerAnswerStatements.companyId, companyId), eq(ownerAnswerStatements.runId, runId), ne(ownerAnswerStatements.reason, "")))
    .returning({ id: ownerAnswerStatements.id });
  return cleared.length > 0;
}
