import { sql } from "drizzle-orm";
import { index, jsonb, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";

// The last reference to a stopped box must survive deletion of the environment, lease, run or company.
// A same-run reacquisition can reuse the lease id. Only the server rotates the epoch, before resuming a box.
export const piCustodyDebts = pgTable("pi_custody_debts", {
  epoch: uuid("epoch").defaultRandom().primaryKey(),
  companyId: uuid("company_id").notNull(),
  provider: text("provider").notNull(),
  providerLeaseId: text("provider_lease_id").notNull(),
  leaseId: uuid("lease_id").notNull(),
  status: text("status").$type<"open" | "covered" | "waived">().notNull().default("open"),
  dueAt: timestamp("due_at", { withTimezone: true }).defaultNow(),
  evidence: jsonb("evidence").$type<Record<string, unknown>>().notNull().default({}),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
}, t => [
  uniqueIndex("pi_custody_box_epoch_idx").on(t.companyId, t.provider, t.providerLeaseId, t.epoch),
  index("pi_custody_due_idx").on(t.dueAt, t.epoch).where(sql`${t.status} = 'open'`),
]);
