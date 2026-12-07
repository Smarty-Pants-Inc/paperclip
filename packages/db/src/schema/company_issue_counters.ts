import { integer, pgTable, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/** The last task number reserved in a company. It has its own row so that
 * numbering a task does not rewrite the company row that run admission locks. */
export const companyIssueCounters = pgTable("company_issue_counters", {
  companyId: uuid("company_id").primaryKey().references(() => companies.id, { onDelete: "cascade" }),
  counter: integer("counter").notNull(),
});
