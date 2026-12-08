import { sql } from "drizzle-orm";
import { check, integer, pgTable, text, uuid } from "drizzle-orm/pg-core";
import { companyTransferRuns } from "./company_transfer_runs.js";
import { pluginJobRuns } from "./plugin_jobs.js";

export const processWorkClaims = pgTable("process_work_claims", {
  id: uuid("id").primaryKey().defaultRandom(),
  transferRunId: uuid("transfer_run_id").unique().references(() => companyTransferRuns.id, { onDelete: "cascade" }),
  pluginJobRunId: uuid("plugin_job_run_id").unique().references(() => pluginJobRuns.id, { onDelete: "cascade" }),
  bootId: uuid("boot_id").notNull(),
  processSpace: text("process_space").notNull(),
  pid: integer("pid").notNull(),
  processStartedAt: text("process_started_at"),
}, (table) => ({
  oneRun: check("process_work_claims_one_run", sql`num_nonnulls(${table.transferRunId}, ${table.pluginJobRunId}) = 1`),
}));
