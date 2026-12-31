import { and, eq, ne, sql } from "drizzle-orm";
import { type Db, issues, issueThreadInteractions } from "@paperclipai/db";
import { RESPONSIBILITY_DASHBOARD_ORIGIN_KIND } from "@paperclipai/shared";
import { z } from "zod";
import { collapsePendingConfirmationsToNewest, loadNewestSettledConfirmationAt } from "../attention-source-eligibility.js";
import { instanceSettingsService } from "../instance-settings.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { attentionIssueCondition } from "../issue-visibility.js";
import { type Capability, boundedLimit, object, pathId, pick, rows, task } from "./contracts.js";

// Fork: a person's assistant on another server reads the cards on a task that name that person (questions, confirmations,
// checklists, verdicts) and no others. Off until an administrator of this server turns it on. Read only: a card is answered in Paperclip.
// Only the fields named here leave: a card's tool arguments, secret proposal and authorization details stay behind, and a card
// of any other kind shows its state alone.
type Fields = Record<string, unknown>;
const cardFields = ["id", "kind", "title", "summary", "createdByAgentId", "createdByUserId", "addresseeUserId", "addresseeAgentId",
  "createdAt", "resolvedAt", "dismissedAt"];
const promptFields = ["prompt", "detailsMarkdown", "acceptLabel", "rejectLabel"];
const endFields = ["outcome", "reason", "cancelled", "cancellationReason"];
const option = (v: unknown) => pick(v, ["id", "label", "description"]);

const content: Record<string, (payload: Fields, result: Fields) => { asked: Fields; answer: Fields }> = {
  ask_user_questions: (payload, result) => ({
    asked: { questions: rows(payload.questions).map((v) => ({ ...pick(v, ["id", "prompt", "helpText", "selectionMode", "required"]), options: rows(object(v).options).map(option) })) },
    answer: { answers: rows(result.answers).map((v) => pick(v, ["questionId", "optionIds", "otherText"])) },
  }),
  // The details of a card that holds a tool call, a secret or a sign-in quote that call: such a card shows its prompt alone.
  request_confirmation: (payload) => ({ asked: pick(payload, payload.toolAction || payload.secretProposal || payload.connectionAuthorization ? ["prompt"] : promptFields), answer: {} }),
  request_checkbox_confirmation: (payload, result) => ({
    asked: { ...pick(payload, promptFields), options: rows(payload.options).map(option) },
    answer: pick(result, ["selectedOptionIds"]),
  }),
  request_item_verdicts: (payload, result) => ({
    asked: { ...pick(payload, ["prompt", "detailsMarkdown"]), items: rows(payload.items).map(option) },
    answer: { items: rows(result.items).map((v) => pick(v, ["id", "verdict", "reason"])) },
  }),
};

/** The person gave this decision themselves. One that an agent or a run recorded is not theirs, even about their own words. */
const gaveIt = (personId: string, decision: Fields) =>
  decision.resolvedByUserId === personId && !decision.resolvedByAgentId && !decision.resolvedByRunId;
/** The person closed this card. A card that expired was closed by events: a later comment, a newer card, the end of the task. */
const closedIt = (personId: string, card: Fields) => !["pending", "expired"].includes(String(card.status)) && gaveIt(personId, card);
/** The decisions on a card's items that this person gave: each item has its own giver, whoever closed the card. */
const ownItems = (personId: string, card: Fields) => rows(object(card.result).items).filter((item) => gaveIt(personId, object(item)));

/**
 * The cards on the task that still wait, by the rules of the Inbox: the task is one it lists, a newer confirmation for the same
 * person hasn't taken a card's place, and the card is neither set aside nor left behind by the conversation. What a person only
 * archived in their own Inbox still waits.
 */
async function waitingCardIds(db: Db, companyId: string, taskId: string) {
  const pending = await db.select({
    id: issueThreadInteractions.id, issueId: issueThreadInteractions.issueId, kind: issueThreadInteractions.kind,
    createdAt: issueThreadInteractions.createdAt, payload: issueThreadInteractions.payload,
    addresseeUserId: issueThreadInteractions.addresseeUserId, addresseeAgentId: issueThreadInteractions.addresseeAgentId,
    active: sql<boolean>`${activeIssueInteractionCondition()}`,
  }).from(issueThreadInteractions).innerJoin(issues, eq(issues.id, issueThreadInteractions.issueId)).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, taskId), eq(issueThreadInteractions.status, "pending"),
    attentionIssueCondition(true), ne(issues.originKind, RESPONSIBILITY_DASHBOARD_ORIGIN_KIND),
  ));
  const newest = collapsePendingConfirmationsToNewest(pending, await loadNewestSettledConfirmationAt(db, companyId, [taskId]));
  return new Set<unknown>(newest.filter((card) => card.active).map((card) => card.id));
}

/** What leaves of one card. Its answer, how it ended and who ended it show only as far as this person decided them. */
function shownCard(personId: string, card: Fields, waits: boolean) {
  const closed = closedIt(personId, card), items = ownItems(personId, card);
  const parts = Object.hasOwn(content, String(card.kind)) ? content[String(card.kind)]!(object(card.payload), { ...object(card.result), items }) : null;
  const answer = closed ? { ...pick(card.result, endFields), ...parts?.answer } : items.length > 0 ? parts?.answer ?? null : null;
  return {
    ...pick(card, cardFields),
    // "accepted" or "rejected" is itself an answer, so a card that somebody else closed is only "resolved".
    status: closed || ["pending", "expired"].includes(String(card.status)) ? card.status : "resolved",
    waiting: waits,
    ...(closed ? { resolvedByUserId: personId } : {}),
    ...(parts ? { asked: parts.asked, answer } : {}),
  };
}

const listTaskQuestions = (db: Db): Capability => ({
  name: "paperclip_list_task_questions",
  description: "Read the question cards on a task that name the connected person: the questions, confirmations, checklists and verdicts that agents ask this person, newest first. waiting says whether a card still waits for an answer. answer holds only what this person decided; a card that somebody else closed is \"resolved\", without its answer. A card for somebody else is neither listed nor counted. A card that names nobody is neither listed nor counted, so an empty list doesn't mean that nothing waits for this person. Read only: this connection cannot answer, withdraw or dismiss a card; the person answers it on the task's page.",
  schema: z.object({ ...task, status: z.enum(["pending", "resolved"]).optional().describe("pending: only cards that still wait. resolved: only cards that no longer wait, also one that was set aside. Omit for both."), limit: boundedLimit }).strict(),
  run: async (p, a, api, origin) => {
    const taskId = String(a.taskId), base = `/issues/${pathId(taskId)}`, companyId = p.grant.companyId, personId = p.grant.userId;
    // The task page's own routes decide first whether this person may read the task at all.
    const identifier = object(await api(p, "GET", base)).identifier ?? taskId;
    const cards = rows(await api(p, "GET", `${base}/interactions`)).map(object);
    const waiting = await waitingCardIds(db, companyId, taskId);
    // A card on a closed task may still be stored as waiting; the route reports it as expired.
    const waits = (card: Fields) => card.status === "pending" && waiting.has(card.id);
    // Every card that doesn't name this person stays out, also out of the count.
    const own = cards.filter((card) => card.addresseeUserId === personId)
      .filter((card) => !a.status || waits(card) === (a.status === "pending"))
      .sort((x, y) => String(y.createdAt).localeCompare(String(x.createdAt)));
    return {
      total: own.length,
      questions: own.slice(0, Number(a.limit)).map((card) => shownCard(personId, card, waits(card))),
      taskUrl: `${origin}/${pathId(p.company.issuePrefix)}/issues/${pathId(identifier)}`,
    };
  },
});

/** The call exists only while an administrator of this server has it on. The setting is read fresh, so off is off at once. */
export async function questionCardCapabilities(db: Db): Promise<Capability[]> {
  const { enableAssistantQuestionCards } = await instanceSettingsService(db).getExperimentalReadOnly();
  return enableAssistantQuestionCards ? [listTaskQuestions(db)] : [];
}
