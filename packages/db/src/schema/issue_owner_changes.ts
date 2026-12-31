import { integer, pgTable, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { issues } from "./issues.js";

/**
 * Ours. How often a task's user assignee, project, parent, channel or responsible person has really changed. A card or an
 * approval that recorded whose it was when it was made (recorded_task_state) compares it (server owner-answer-record.ts).
 *
 * - One row per task that has had such a change; no row means 0. Only the database trigger paperclip_issue_owner_change
 *   writes it, in the transaction of the change.
 * - A row goes only together with its task. Never delete one or set one back: a record from before the change would hold again.
 * - Kept apart from `issues`, so no answer, saved copy or list of changes of a task can carry it.
 */
export const issueOwnerChanges = pgTable("issue_owner_changes", {
  issueId: uuid("issue_id").primaryKey().references(() => issues.id, { onDelete: "cascade" }),
  companyId: uuid("company_id").notNull().references(() => companies.id),
  changeCount: integer("change_count").notNull(),
});
