import { sql } from "drizzle-orm";
import { bigint, boolean, check, pgTable, uuid } from "drizzle-orm/pg-core";

// A company's kept queue bytes and largest outstanding claim. No FK: the queue and this
// charge outlive the company. Null distinguishes no claim from a claim for zero bytes.
export const keptStorageUsage = pgTable("kept_storage_usage", {
  companyId: uuid("company_id").primaryKey(),
  keptBytes: bigint("kept_bytes", { mode: "number" }).notNull().default(0),
  reservedBytes: bigint("reserved_bytes", { mode: "number" }),
});

// Losing even one charge invalidates the sum for every server until a repair commits.
// This marker contains no company data and is never set by a queue or reservation write.
export const keptStorageReady = pgTable(
  "kept_storage_ready",
  { ready: boolean("ready").primaryKey().default(true) },
  (table) => [check("kept_storage_ready_true", sql`${table.ready}`)],
);
