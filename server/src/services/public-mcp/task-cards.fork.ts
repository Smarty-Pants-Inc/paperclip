import { z } from "zod";
import { type Capability, boundedLimit, object, pathId, pick, rows, task } from "./contracts.js";

// Fork: an assistant connection reads the cards on a task (questions, confirmations, checklists, verdicts) with their state
// and the answer. Read only: a card is answered in Paperclip. Only the fields named here leave: a card's tool arguments,
// secret proposal, authorization details and decision page stay behind, and a card of any other kind shows its state alone.
const cardFields = ["id", "kind", "status", "title", "summary", "createdByAgentId", "createdByUserId", "addresseeUserId", "addresseeAgentId",
  "resolvedByUserId", "resolvedByAgentId", "createdAt", "resolvedAt", "dismissedAt"];
const promptFields = ["prompt", "detailsMarkdown", "acceptLabel", "rejectLabel"];
const endFields = ["outcome", "reason", "cancelled", "cancellationReason", "expirationReason"];
const option = (v: unknown) => pick(v, ["id", "label", "description"]);

const content: Record<string, (payload: Record<string, unknown>, result: Record<string, unknown>) => { asked: Record<string, unknown>; answer: Record<string, unknown> }> = {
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
    answer: { ...pick(result, ["complete"]), items: rows(result.items).map((v) => pick(v, ["id", "verdict", "reason"])) },
  }),
  request_decision_view: (payload, result) => ({ asked: pick(payload, ["prompt"]), answer: pick(result, ["summary", "value"]) }),
};

export const taskCardCapabilities: Capability[] = [{
  name: "paperclip_list_task_questions",
  description: "Read the question cards on a task: questions, confirmations, checklists and verdicts that agents asked a person, newest first, each with its status (pending means it still waits) and, once resolved, the answer and who gave it. Read only: this connection cannot answer, withdraw or dismiss a card; the person answers it on the task's page.",
  schema: z.object({ ...task, status: z.enum(["pending", "resolved"]).optional().describe("pending: only cards that still wait. resolved: only cards that no longer wait. Omit for both."), limit: boundedLimit }).strict(),
  run: async (p, a, api, origin) => {
    const base = `/issues/${pathId(a.taskId)}`;
    const identifier = object(await api(p, "GET", base)).identifier ?? a.taskId;
    const cards = rows(await api(p, "GET", `${base}/interactions`)).map(object)
      .filter((card) => !a.status || (card.status === "pending") === (a.status === "pending"))
      .sort((x, y) => String(y.createdAt).localeCompare(String(x.createdAt)));
    return {
      total: cards.length,
      questions: cards.slice(0, Number(a.limit)).map((card) => {
        const result = object(card.result);
        const shown = Object.hasOwn(content, String(card.kind)) ? content[String(card.kind)]!(object(card.payload), result) : null;
        return { ...pick(card, cardFields), ...(shown ? { asked: shown.asked, answer: card.status === "pending" ? null : { ...pick(result, endFields), ...shown.answer } } : {}) };
      }),
      taskUrl: `${origin}/${pathId(p.company.issuePrefix)}/issues/${pathId(identifier)}`,
    };
  },
}];
