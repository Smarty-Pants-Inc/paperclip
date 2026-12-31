import { sql } from "drizzle-orm";
import { pgTable, uuid, bigint, text, timestamp, index } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { heartbeatRuns } from "./heartbeat_runs.js";
import { assets } from "./assets.js";

export const runnerApiResponseReservations = pgTable("runner_api_response_reservations", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  runId: uuid("run_id").references(() => heartbeatRuns.id, { onDelete: "set null" }),
  assetId: uuid("asset_id").references(() => assets.id, { onDelete: "cascade" }),
  reservedBytes: bigint("reserved_bytes", { mode: "number" }).notNull(),
  pendingDeleteObjectKey: text("pending_delete_object_key"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  // Fork: the number of the transaction that inserted the row. The database sets it, also for an older release. Never set
  // or change it, and never raise reserved_bytes after the insert: runner-api-capture-room.fork.ts relies on both. Rows
  // from before this column have none.
  insertedXact: bigint("inserted_xact", { mode: "number" }).default(sql`(pg_current_xact_id()::text)::bigint`),
}, table => ({
  companyIdx: index("runner_api_response_reservations_company_idx").on(table.companyId),
  assetIdx: index("runner_api_response_reservations_asset_idx").on(table.assetId),
  companyXactIdx: index("runner_api_response_reservations_company_xact_idx").on(table.companyId, table.insertedXact)
    .concurrently().where(sql`${table.insertedXact} is not null`),
}));
