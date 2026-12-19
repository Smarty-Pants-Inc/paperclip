import { pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * Ours. The runs that read through their responsible person's own permissions (a task search, a task or document read,
 * an API read, a skill or a connected tool, or context prepared as that person): their conversation may hold what only
 * that person may see, so it never continues for another person. One row per run, written once, before the read;
 * firstSource names the first tool, or the prepared context ("preparation:...").
 */
export const personScopedReads = pgTable("person_scoped_reads", {
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  runId: uuid("run_id").notNull(),
  firstSource: text("first_source").notNull(),
  firstReadAt: timestamp("first_read_at", { withTimezone: true }).notNull().defaultNow(),
}, t => [
  primaryKey({ columns: [t.companyId, t.runId], name: "person_scoped_reads_pk" }),
]);
