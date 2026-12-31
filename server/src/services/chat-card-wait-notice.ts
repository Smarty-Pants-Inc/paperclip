import { and, asc, eq, inArray, isNull, or } from "drizzle-orm";
import { issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { logActivity, publishActivity, type ActivityPublication } from "./activity-log.js";

/**
 * Ours: when a chat turn ends waiting on a card it made for the chat's owner (a question or a confirmation) and wrote no
 * reply after the person's message, the chat itself says nothing, and the person may not see the card. The product posts
 * one FIXED line, built here by code (never by a model and never from a card's text), naming only the kinds of card that
 * wait and linking the first of them in the chat. Once per run.
 *
 * The line is a system notice that is NOT one of the run's comments: it carries no created_by_run_id (run-comment
 * readers such as the run-completion and reply checks never see it); its run is kept in its client request key
 * (card-wait-notice:<runId>), which also makes it once per run. It is not conversation history either: a fresh
 * session's handoff leaves it out (native-session-handoff.ts, CHAT_CARD_WAIT_NOTICE_KEY_PREFIX).
 */
export const CHAT_CARD_WAIT_NOTICE_PREFIX = "Waiting for you:";
export const CHAT_CARD_WAIT_NOTICE_KEY_PREFIX = "card-wait-notice:";
const ACTIONABLE_KINDS = ["ask_user_questions", "request_confirmation"] as const;
const cardWaitNoticeKey = (runId: string) => `${CHAT_CARD_WAIT_NOTICE_KEY_PREFIX}${runId}`;

function counted(count: number, one: string, many: string) {
  return count === 1 ? `a ${one}` : `${count} ${many}`;
}

/** The fixed line: how many questions and confirmations wait, and a link to the first of them in this chat. */
export function chatCardWaitNoticeBody(counts: { questions: number; confirmations: number }, firstInteractionId: string) {
  const parts = [
    ...(counts.questions ? [counted(counts.questions, "question", "questions")] : []),
    ...(counts.confirmations ? [counted(counts.confirmations, "confirmation", "confirmations")] : []),
  ];
  return `${CHAT_CARD_WAIT_NOTICE_PREFIX} ${parts.join(" and ")} in this chat. [Answer here](#interaction-${encodeURIComponent(firstInteractionId)}).`;
}

/**
 * Post the line for this run's actionable cards for the chat's owner, unless the run already has one or wrote a reply.
 * Actionable: pending, not dismissed, addressed to no agent, and addressed to the owner or to no person (a native
 * confirmation names none; the chat's owner is the one who answers it).
 */
export async function ensureChatCardWaitNotice(db: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string; ownerUserId: string | null;
}) {
  if (!input.ownerUserId) return;
  const ownerUserId = input.ownerUserId;
  const { issueService } = await import("./issues.js");
  const publications: ActivityPublication[] = [];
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
    // Rechecked under the issue lock: a reply of the run's agent written since the settlement decided (a recovered or
    // late presentation of the run's prose) is the answer, and the line stays silent.
    const [reply] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      eq(issueComments.createdByRunId, input.runId), eq(issueComments.authorAgentId, input.agentId),
      isNull(issueComments.deletedAt),
    )).limit(1);
    if (reply) return;
    const cards = await tx.select({ id: issueThreadInteractions.id, kind: issueThreadInteractions.kind })
      .from(issueThreadInteractions).where(and(
        eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
        eq(issueThreadInteractions.sourceRunId, input.runId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
        eq(issueThreadInteractions.status, "pending"), isNull(issueThreadInteractions.dismissedAt),
        inArray(issueThreadInteractions.kind, [...ACTIONABLE_KINDS]), isNull(issueThreadInteractions.addresseeAgentId),
        or(eq(issueThreadInteractions.addresseeUserId, ownerUserId), isNull(issueThreadInteractions.addresseeUserId)),
      )).orderBy(asc(issueThreadInteractions.createdAt), asc(issueThreadInteractions.id));
    const counts = {
      questions: cards.filter(card => card.kind === "ask_user_questions").length,
      confirmations: cards.filter(card => card.kind === "request_confirmation").length,
    };
    if (!cards[0]) return;
    const body = chatCardWaitNoticeBody(counts, cards[0].id);
    const notice = await issueService(tx as unknown as Db).addComment(input.issueId, body, {}, {
      authorType: "system",
      clientRequestId: cardWaitNoticeKey(input.runId),
      presentation: { kind: "system_notice", tone: "info", title: "Waiting for you", detailsDefaultOpen: true, density: "compact" },
    }, tx);
    // Published like any new comment, after the commit, so an open chat refreshes.
    await logActivity(tx as unknown as Db, {
      companyId: input.companyId, actorType: "system", actorId: "conversation", action: "issue.comment_added",
      entityType: "issue", entityId: input.issueId,
      details: { commentId: notice.id, source: "card_wait_notice", sourceRunId: input.runId },
    }, publications);
  });
  for (const publication of publications) publishActivity(publication);
}
