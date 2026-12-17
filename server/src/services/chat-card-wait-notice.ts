import { and, asc, eq, isNull, like } from "drizzle-orm";
import { companies, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";

/**
 * Ours: when a chat turn ends waiting on a card it made (a question or a confirmation for the person) and wrote no reply
 * after the person's message, the chat itself says nothing, and the person may not see the card. The product posts one
 * fixed line, built here by code (never by a model), naming the card(s) and linking the person's inbox. Once per run.
 */
export const CHAT_CARD_WAIT_NOTICE_PREFIX = "Waiting for you:";

const KIND_LABELS: Record<string, string> = {
  ask_user_questions: "a question",
  request_confirmation: "a confirmation",
};

function cardLabel(card: { title: string | null; kind: string }) {
  const title = card.title?.replace(/\s+/g, " ").trim();
  if (title) return `“${title.length > 120 ? `${title.slice(0, 119)}…` : title}”`;
  return KIND_LABELS[card.kind] ?? "a request";
}

function joined(labels: string[]) {
  return labels.length <= 1 ? labels.join("") : `${labels.slice(0, -1).join(", ")} and ${labels.at(-1)}`;
}

/** The fixed line: the card(s) by title (or what they ask) and the person's inbox (their Mine view). */
export function chatCardWaitNoticeBody(cards: Array<{ title: string | null; kind: string }>, companyPrefix: string) {
  return `${CHAT_CARD_WAIT_NOTICE_PREFIX} ${joined(cards.map(cardLabel))}. Answer in your inbox: [Mine](/${companyPrefix}/inbox/mine).`;
}

/** Post the line for this run's pending cards on the chat, unless the run already has one. */
export async function ensureChatCardWaitNotice(db: Db, input: { companyId: string; issueId: string; runId: string; agentId: string }) {
  const { issueService } = await import("./issues.js");
  await db.transaction(async (tx) => {
    const [issue] = await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId))).for("update");
    if (!issue) return;
    const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      eq(issueComments.createdByRunId, input.runId), eq(issueComments.authorType, "system"),
      like(issueComments.body, `${CHAT_CARD_WAIT_NOTICE_PREFIX}%`), isNull(issueComments.deletedAt),
    )).limit(1);
    if (existing) return;
    const cards = await tx.select({ title: issueThreadInteractions.title, kind: issueThreadInteractions.kind })
      .from(issueThreadInteractions).where(and(
        eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
        eq(issueThreadInteractions.sourceRunId, input.runId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
        eq(issueThreadInteractions.status, "pending"),
      )).orderBy(asc(issueThreadInteractions.createdAt), asc(issueThreadInteractions.id));
    if (!cards.length) return;
    const [company] = await tx.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, input.companyId));
    if (!company?.prefix) return;
    await issueService(tx as unknown as Db).addComment(input.issueId, chatCardWaitNoticeBody(cards, company.prefix),
      { runId: input.runId }, { authorType: "system" }, tx);
  });
}
