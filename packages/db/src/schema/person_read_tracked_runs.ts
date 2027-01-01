import { integer, pgTable, primaryKey, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * Ours. The runs whose reads were counted from their first claim (person_scoped_reads): written by the release that
 * counts them when it claims a run that never started before. A run claimed by an earlier build, or started before the
 * upgrade, has no row, so a conversation it wrote never continues for another person.
 */
export const personReadTrackedRuns = pgTable("person_read_tracked_runs", {
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  runId: uuid("run_id").notNull(),
  trackingVersion: integer("tracking_version").notNull(),
  claimedAt: timestamp("claimed_at", { withTimezone: true }).notNull().defaultNow(),
}, t => [
  primaryKey({ columns: [t.companyId, t.runId], name: "person_read_tracked_runs_pk" }),
]);
