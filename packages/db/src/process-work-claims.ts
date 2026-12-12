import { sql } from "drizzle-orm";
import { check, integer, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companyTransferRuns } from "./schema/company_transfer_runs.js";
import { pluginJobRuns } from "./schema/plugin_jobs.js";
import type { Db } from "./client.js";

// Only split-process deployments use this table, so it is not part of the
// migration sequence (drizzle-kit reads ./schema). A server with
// PAPERCLIP_CROSS_PROCESS_WORK enabled creates it at startup.
export const processWorkClaims = pgTable("process_work_claims", {
  id: uuid("id").primaryKey().defaultRandom(),
  transferRunId: uuid("transfer_run_id").unique().references(() => companyTransferRuns.id, { onDelete: "cascade" }),
  pluginJobRunId: uuid("plugin_job_run_id").unique().references(() => pluginJobRuns.id, { onDelete: "cascade" }),
  bootId: uuid("boot_id").notNull(),
  processSpace: text("process_space").notNull(),
  pid: integer("pid").notNull(),
  processStartedAt: text("process_started_at"),
  /** When the owner took the claim; the owner's instance lease must outlive it. */
  claimedAt: timestamp("claimed_at", { withTimezone: true }).notNull().defaultNow(),
  /** The claiming boot's role, fixed per boot: "api" never owns runs. Null on rows written before it. */
  claimantRole: text("claimant_role").$type<"api" | "controller">(),
}, (table) => ({
  oneRun: check("process_work_claims_one_run", sql`num_nonnulls(${table.transferRunId}, ${table.pluginJobRunId}) = 1`),
}));

/** Create the claim table if it is missing. Concurrent starts take one lock. */
export async function provisionProcessWorkClaims(db: Pick<Db, "transaction">): Promise<void> {
  await db.transaction(async (tx) => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:process_work_claims', 0))`);
    await tx.execute(sql`CREATE TABLE IF NOT EXISTS "process_work_claims" (
      "id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
      "transfer_run_id" uuid,
      "plugin_job_run_id" uuid,
      "boot_id" uuid NOT NULL,
      "process_space" text NOT NULL,
      "pid" integer NOT NULL,
      "process_started_at" text,
      "claimed_at" timestamp with time zone DEFAULT now() NOT NULL,
      "claimant_role" text,
      CONSTRAINT "process_work_claims_transfer_run_id_unique" UNIQUE("transfer_run_id"),
      CONSTRAINT "process_work_claims_plugin_job_run_id_unique" UNIQUE("plugin_job_run_id"),
      CONSTRAINT "process_work_claims_one_run" CHECK (num_nonnulls("process_work_claims"."transfer_run_id", "process_work_claims"."plugin_job_run_id") = 1),
      CONSTRAINT "process_work_claims_transfer_run_id_company_transfer_runs_id_fk" FOREIGN KEY ("transfer_run_id") REFERENCES "public"."company_transfer_runs"("id") ON DELETE cascade ON UPDATE no action,
      CONSTRAINT "process_work_claims_plugin_job_run_id_plugin_job_runs_id_fk" FOREIGN KEY ("plugin_job_run_id") REFERENCES "public"."plugin_job_runs"("id") ON DELETE cascade ON UPDATE no action
    )`);
    // A table created by an earlier build lacks the claim time or the claimant's role. Alter it
    // only then, so a routine start takes no exclusive lock on the table.
    await tx.execute(sql`DO $$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'process_work_claims'::regclass
        AND attname = 'claimed_at' AND NOT attisdropped) THEN
        ALTER TABLE "process_work_claims" ADD COLUMN "claimed_at" timestamp with time zone DEFAULT now() NOT NULL;
      END IF;
      IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'process_work_claims'::regclass
        AND attname = 'claimant_role' AND NOT attisdropped) THEN
        ALTER TABLE "process_work_claims" ADD COLUMN "claimant_role" text;
      END IF;
    END $$`);
  });
}
