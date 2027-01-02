import { and, asc, eq, inArray, isNull } from "drizzle-orm";
import { agents, issueComments, issues, ownerAnswerStatements, type Db } from "@paperclipai/db";
import type { AnswerForPerson } from "@paperclipai/shared";
import { withoutMessageId } from "./activity-message-ids.js";
import { issueReadSqlCondition, type AuthorizationActor } from "./authorization.js";
import { knownTouches, reservingTouches } from "./item-mark.js";

/**
 * Which of these messages stand in a chat that this reader may open, each with its chat. The one place that says it, for
 * every answer of the server that could name a person's message: to anybody else the server says only that there were words
 * of the person's, never which. With `stillThere`, a message that its author deleted is left out too: its place in the chat is empty.
 */
export async function messagesReaderMayOpen(db: Db, reader: AuthorizationActor, companyId: string, commentIds: readonly string[], stillThere = false): Promise<Map<string, string>> {
  if (commentIds.length === 0) return new Map();
  const rows = await db.select({ id: issueComments.id, issueId: issueComments.issueId }).from(issueComments)
    .innerJoin(issues, and(eq(issues.id, issueComments.issueId), eq(issues.companyId, issueComments.companyId)))
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, [...new Set(commentIds)]),
      stillThere ? isNull(issueComments.deletedAt) : undefined, await issueReadSqlCondition(db, reader)));
  return new Map(rows.map((row) => [row.id, row.issueId]));
}

/**
 * What a person's primary agent said with each answer it gave for them on one item, oldest first. The caller has checked that
 * the reader may read the item. `words` is null when the item needed no words of the person's and the agent named none;
 * `words.message` is there only while the message is, and only for a reader who may open the chat it stands in.
 */
export async function answersForPerson(db: Db, reader: AuthorizationActor, item: { companyId: string } & ({ interactionId: string } | { approvalId: string })): Promise<AnswerForPerson[]> {
  const statements = await db.select({ statement: ownerAnswerStatements, agentName: agents.name }).from(ownerAnswerStatements)
    .innerJoin(agents, and(eq(agents.id, ownerAnswerStatements.agentId), eq(agents.companyId, ownerAnswerStatements.companyId)))
    .where(and(eq(ownerAnswerStatements.companyId, item.companyId), "interactionId" in item
      ? eq(ownerAnswerStatements.interactionId, item.interactionId) : eq(ownerAnswerStatements.approvalId, item.approvalId)))
    .orderBy(asc(ownerAnswerStatements.createdAt), asc(ownerAnswerStatements.id));
  const mayOpen = await messagesReaderMayOpen(db, reader, item.companyId,
    statements.flatMap(({ statement }) => statement.citedCommentId ? [statement.citedCommentId] : []), true);
  return statements.map(({ statement: { agentId, forUserId, askerTouches, touches, reason, citedCommentId, createdAt }, agentName }) => {
    const chat = citedCommentId ? mayOpen.get(citedCommentId) : undefined;
    // A message that is gone was there when it was named: a reserved item was never answered without one.
    const hadWords = citedCommentId !== null || askerTouches === null || reservingTouches([...knownTouches(askerTouches) ?? [], ...knownTouches(touches) ?? []]).length > 0;
    return { agentId, agentName, forUserId, askerTouches, touches, reason, answeredAt: createdAt.toISOString(),
      words: hadWords ? { message: chat ? { issueId: chat, commentId: citedCommentId! } : null } : null };
  });
}

/**
 * Activity rows as this reader may see them: the id of a person's message only where the reader may open the chat it stands in.
 * The saved rows stay whole. The same array comes back when nothing is left out.
 */
export async function withoutUnopenableMessageIds<T extends { details: Record<string, unknown> | null }>(db: Db, reader: AuthorizationActor, companyId: string, rows: T[]): Promise<T[]> {
  const named = (row: T) => typeof row.details?.originCommentId === "string" ? row.details.originCommentId : null;
  const ids = rows.flatMap((row) => named(row) ?? []);
  if (ids.length === 0) return rows;
  const mayOpen = await messagesReaderMayOpen(db, reader, companyId, ids);
  if (ids.every((id) => mayOpen.has(id))) return rows;
  return rows.map((row) => { const id = named(row); return id && !mayOpen.has(id) ? { ...row, details: withoutMessageId(row.details) } : row; });
}
