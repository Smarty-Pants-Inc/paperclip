import { and, eq, sql } from "drizzle-orm";
import { issueThreadInteractions, toolInvocations, toolMcpElicitations, toolMcpTasks, type Db } from "@paperclipai/db";
import {
  MCP_ELICITATION_ROUND_CARD_KEY_PREFIX,
  MCP_RECORDED_CALL_CARD_KEY_PREFIX,
  MCP_TASK_INPUT_CARD_KEY_PREFIX,
} from "./mcp-elicitation.js";

/**
 * A connected app's question: the card the tool gateway makes from an app's form (`createElicitationCard`,
 * services/tool-gateway.ts). Its answer becomes the server's answer to that app (`elicitationResponseForCard`,
 * services/mcp-elicitation.ts), and an app's form can be a first-run consent, so a person's own primary agent never
 * answers it for them: it stays the person's.
 *
 * It is told apart by the gateway's own stored link between the card and the app's form, never by the card's text.
 * The gateway keys each such card by the row it keeps for the form, and finds the card again by that key:
 * - a question round (`tool_mcp_elicitations`) saves each card's key in `questions[].cardKey` before the card exists;
 * - an MCP Task's input request (`tool_mcp_tasks`) is put on a card keyed by the task record;
 * - a form in a recorded tool call's result is put on a card keyed by that call (`tool_invocations`).
 * The key (the same prefixes as `isAppQuestionCardKey`) is only where to look: a card counts as an app's question
 * when the gateway's own row, in the card's company (and on the card's task, where the row keeps one), names it.
 */
export type ConnectedAppQuestionLink = { source: "elicitation_round" | "mcp_task_input" | "recorded_tool_call"; rowId: string };

const UUID = "([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})";
const ROUND_KEY = new RegExp(`^${MCP_ELICITATION_ROUND_CARD_KEY_PREFIX}${UUID}:`, "i");
const TASK_INPUT_KEY = new RegExp(`^${MCP_TASK_INPUT_CARD_KEY_PREFIX}${UUID}:`, "i");
const RECORDED_CALL_KEY = new RegExp(`^${MCP_RECORDED_CALL_CARD_KEY_PREFIX}${UUID}$`, "i");

/** The gateway's stored link from this card to an app's form, or null when no gateway row names it. */
export async function connectedAppQuestionLink(
  db: Db,
  card: { companyId: string; issueId: string; id: string },
): Promise<ConnectedAppQuestionLink | null> {
  const [row] = await db
    .select({ kind: issueThreadInteractions.kind, idempotencyKey: issueThreadInteractions.idempotencyKey })
    .from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.id, card.id), eq(issueThreadInteractions.companyId, card.companyId),
      eq(issueThreadInteractions.issueId, card.issueId)))
    .limit(1);
  // The gateway makes only question cards, and always with a key.
  if (!row || row.kind !== "ask_user_questions" || !row.idempotencyKey) return null;
  const key = row.idempotencyKey;

  const round = ROUND_KEY.exec(key)?.[1];
  if (round) {
    const [saved] = await db.select({ id: toolMcpElicitations.id }).from(toolMcpElicitations).where(and(
      eq(toolMcpElicitations.id, round.toLowerCase()), eq(toolMcpElicitations.companyId, card.companyId),
      eq(toolMcpElicitations.issueId, card.issueId),
      sql`${toolMcpElicitations.questions} @> ${JSON.stringify([{ cardKey: key }])}::jsonb`,
    )).limit(1);
    if (saved) return { source: "elicitation_round", rowId: saved.id };
  }

  const task = TASK_INPUT_KEY.exec(key)?.[1];
  if (task) {
    const [saved] = await db.select({ id: toolMcpTasks.id }).from(toolMcpTasks).where(and(
      eq(toolMcpTasks.id, task.toLowerCase()), eq(toolMcpTasks.companyId, card.companyId),
      eq(toolMcpTasks.issueId, card.issueId),
    )).limit(1);
    if (saved) return { source: "mcp_task_input", rowId: saved.id };
  }

  const call = RECORDED_CALL_KEY.exec(key)?.[1];
  if (call) {
    const [saved] = await db.select({ id: toolInvocations.id }).from(toolInvocations).where(and(
      eq(toolInvocations.id, call.toLowerCase()), eq(toolInvocations.companyId, card.companyId),
    )).limit(1);
    if (saved) return { source: "recorded_tool_call", rowId: saved.id };
  }
  return null;
}
