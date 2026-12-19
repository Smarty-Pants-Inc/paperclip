import { pgTable, primaryKey, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * Ours. When a task's content was last withdrawn: a comment deleted, a person's comment edited, a file removed, the
 * description changed, a document removed from the task, a document's text changed without keeping its earlier revision,
 * or a revision deleted. Database triggers write it in the withdrawing transaction, cascades included. A conversation
 * that began before it may hold what was withdrawn, so it never continues for another person. One row per task, only
 * moved later; it goes with its company.
 */
export const taskContentWithdrawals = pgTable("task_content_withdrawals", {
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  issueId: uuid("issue_id").notNull(),
  lastWithdrawnAt: timestamp("last_withdrawn_at", { withTimezone: true }).notNull().defaultNow(),
}, t => [
  primaryKey({ columns: [t.companyId, t.issueId], name: "task_content_withdrawals_pk" }),
]);
