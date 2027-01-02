import { sql } from "drizzle-orm";
import { check, index, jsonb, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { agents } from "./agents.js";
import { approvals } from "./approvals.js";
import { companies } from "./companies.js";
import { heartbeatRuns } from "./heartbeat_runs.js";
import { issueComments } from "./issue_comments.js";
import { issueThreadInteractions } from "./issue_thread_interactions.js";

/**
 * Ours. What a person's own primary agent said when it answered a card or an approval for that person: one row for each answer,
 * written in the answer's own transaction (server owner-answer-statement.ts), and never changed.
 *
 * - An item can have several: one for each time verdicts were given, and one for each decision on an approval that was sent
 *   in again.
 * - Kept apart from the items: whole rows of cards and approvals go out in many answers, and which message of the person's
 *   it was is only for somebody who may open that chat.
 */
export const ownerAnswerStatements = pgTable("owner_answer_statements", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id),
  interactionId: uuid("interaction_id").references(() => issueThreadInteractions.id, { onDelete: "cascade" }),
  approvalId: uuid("approval_id").references(() => approvals.id, { onDelete: "cascade" }),
  agentId: uuid("agent_id").notNull().references(() => agents.id),
  runId: uuid("run_id").references(() => heartbeatRuns.id, { onDelete: "set null" }),
  forUserId: text("for_user_id").notNull(),
  /** The asker's mark as it was at the answer. Null: the item had none, or one that this server does not know. */
  askerTouches: jsonb("asker_touches").$type<string[]>(),
  /** What the agent said that its answer touches. */
  touches: jsonb("touches").$type<string[]>().notNull(),
  /** The agent's one sentence of reason. */
  reason: text("reason").notNull(),
  /** The person's message that the agent named, if it named one. */
  citedCommentId: uuid("cited_comment_id").references(() => issueComments.id, { onDelete: "set null" }),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => [
  index("owner_answer_statements_interaction_idx").on(table.interactionId),
  index("owner_answer_statements_approval_idx").on(table.approvalId),
  check("owner_answer_statements_one_item_check", sql`num_nonnulls(${table.interactionId}, ${table.approvalId}) = 1`),
]);
