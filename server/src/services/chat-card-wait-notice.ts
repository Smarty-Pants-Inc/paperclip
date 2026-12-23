import { and, eq, inArray, isNull } from "drizzle-orm";
import { companies, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";

/**
 * Ours: when a chat turn ends waiting on a card it made for the chat's owner (a question or a confirmation) and wrote no
 * reply after the person's message, the chat itself says nothing, and the person may not see the card. The product posts
 * one FIXED line, built here by code (never by a model and never from a card's text), naming only the kinds of card that
 * wait and linking the person's inbox. Once per run.
 *
 * The line is a system notice that is NOT one of the run's comments: it carries no created_by_run_id (run-comment
 * readers such as the run-completion and reply checks never see it); its run is kept in its client request key
 * (card-wait-notice:<runId>), which also makes it once per run.
 */
export const CHAT_CARD_WAIT_NOTICE_PREFIX = "Waiting for you:";
const ACTIONABLE_KINDS = ["ask_user_questions", "request_confirmation"] as const;
const cardWaitNoticeKey = (runId: string) => `card-wait-notice:${runId}`;

function counted(count: number, one: string, many: string) {
  return count === 1 ? `a ${one}` : `${count} ${many}`;
}

/** The fixed line: how many questions and confirmations wait, and the person's inbox (their Mine view). */
export function chatCardWaitNoticeBody(counts: { questions: number; confirmations: number }, companyPrefix: string) {
  const parts = [
    ...(counts.questions ? [counted(counts.questions, "question", "questions")] : []),
    ...(counts.confirmations ? [counted(counts.confirmations, "confirmation", "confirmations")] : []),
  ];
  return `${CHAT_CARD_WAIT_NOTICE_PREFIX} ${parts.join(" and ")} in this chat. Answer in your inbox: [Mine](/${companyPrefix}/inbox/mine).`;
}

/** Post the line for this run's actionable cards for the chat's owner, unless the run already has one. */
export async function ensureChatCardWaitNotice(db: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string; ownerUserId: string | null;
}) {
  if (!input.ownerUserId) return;
  const { issueService } = await import("./issues.js");
  await db.transaction(async (tx) => {
    const [issue] = await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId))).for("update");
    if (!issue) return;
    const [existing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      eq(issueComments.authorType, "system"), isNull(issueComments.deletedAt),
      eq(issueComments.clientRequestId, cardWaitNoticeKey(input.runId)),
    )).limit(1);
    if (existing) return;
    const cards = await tx.select({ kind: issueThreadInteractions.kind }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.sourceRunId, input.runId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
      eq(issueThreadInteractions.status, "pending"), inArray(issueThreadInteractions.kind, [...ACTIONABLE_KINDS]),
      eq(issueThreadInteractions.addresseeUserId, input.ownerUserId!),
    ));
    const counts = {
      questions: cards.filter(card => card.kind === "ask_user_questions").length,
      confirmations: cards.filter(card => card.kind === "request_confirmation").length,
    };
    if (!counts.questions && !counts.confirmations) return;
    const [company] = await tx.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, input.companyId));
    if (!company?.prefix) return;
    const body = chatCardWaitNoticeBody(counts, company.prefix);
    await issueService(tx as unknown as Db).addComment(input.issueId, body, {}, {
      authorType: "system",
      clientRequestId: cardWaitNoticeKey(input.runId),
      presentation: { kind: "system_notice", tone: "info", title: body, detailsDefaultOpen: true, density: "compact" },
    }, tx);
  });
}
