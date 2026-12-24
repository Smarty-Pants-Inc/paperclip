import { sql } from "drizzle-orm";
import { check, pgTable, text, unique, uuid } from "drizzle-orm/pg-core";
import { approvals } from "./approvals.js";
import { companies } from "./companies.js";
import { issueThreadInteractions } from "./issue_thread_interactions.js";

/**
 * Ours. Whose own card or approval it was when it was made, with the state its tasks and links had then (server
 * owner-answer-record.ts). That person's own primary agent may answer it for them only while this holds.
 *
 * - At most one row for a card or an approval, written once by the server when it makes the item. No row means no record: the
 *   item stays the person's own. A row goes with its item, and before that only when a change to the approval ends it.
 * - Kept apart from both: the state names the tasks above, private ones too, and whole rows of cards and approvals go out in
 *   many answers.
 */
export const ownerAnswerRecords = pgTable("owner_answer_records", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id),
  interactionId: uuid("interaction_id").references(() => issueThreadInteractions.id, { onDelete: "cascade" }),
  approvalId: uuid("approval_id").references(() => approvals.id, { onDelete: "cascade" }),
  recordedForUserId: text("recorded_for_user_id").notNull(),
  recordedTaskState: text("recorded_task_state").notNull(),
}, (table) => [
  unique("owner_answer_records_interaction_uq").on(table.interactionId),
  unique("owner_answer_records_approval_uq").on(table.approvalId),
  check("owner_answer_records_one_item_check", sql`num_nonnulls(${table.interactionId}, ${table.approvalId}) = 1`),
]);
