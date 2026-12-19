import { sql } from "drizzle-orm";
import { check, pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { heartbeatRuns } from "./heartbeat_runs.js";

// Append-only evidence on the successor. Neither a terminal run patch nor a
// controller replay owns this table. The reference contains no tool text.
export const toolOutputRefusals = pgTable("tool_output_refusals", {
  companyId: uuid("company_id").notNull(),
  runId: uuid("run_id").notNull().references(() => heartbeatRuns.id),
  code: text("code").notNull(),
  ref: text("ref").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, table => ({
  pk: primaryKey({ name: "tool_output_refusals_pk", columns: [table.runId, table.ref] }),
  typed: check("tool_output_refusals_typed", sql`${table.code} = 'tool_output_custody_disposition_unmatched' and ${table.ref} ~ '^[0-9a-f]{64}$'`),
}));
