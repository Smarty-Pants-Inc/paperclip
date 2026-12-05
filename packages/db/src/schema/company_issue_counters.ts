import { integer, pgTable, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

export const companyIssueCounters = pgTable("company_issue_counters", {
  companyId: uuid("company_id").primaryKey().references(() => companies.id, { onDelete: "cascade" }),
  // The last reserved number, matching the legacy companies.issue_counter seed.
  nextNumber: integer("next_number").notNull(),
});
