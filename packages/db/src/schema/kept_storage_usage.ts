import { sql } from "drizzle-orm";
import { bigint, boolean, check, pgTable } from "drizzle-orm/pg-core";

// One instance-owned row: what counts against the kept-storage limit while connection content deletion is off.
// kept_bytes is the recorded size of the stored-object deletion queue's kept rows (every row but files); reserved_bytes
// is the bytes held by company deletions claimed but not yet torn down (each company at its largest entry in
// companies.deletion_reservations). Database triggers (migration 0648) keep both in step with every write to those rows,
// at the commit of the transaction that writes them, so a check of the limit compares this one row and no company's rows.
// Server startup maintenance and the standalone demo reseed repair the row from the queue and reservations
// before allowing any checks, since a table-by-table restore can leave the row stale.
export const keptStorageUsage = pgTable(
  "kept_storage_usage",
  {
    id: boolean("id").primaryKey().default(true),
    keptBytes: bigint("kept_bytes", { mode: "number" }).notNull().default(0),
    reservedBytes: bigint("reserved_bytes", { mode: "number" }).notNull().default(0),
  },
  (table) => [check("kept_storage_usage_one_row", sql`${table.id}`)],
);
