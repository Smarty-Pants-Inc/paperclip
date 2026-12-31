import { bigint, index, integer, jsonb, pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";

// One slot per transaction modulo a fixed ceiling, with bounded hints.
// Overflow means "recheck the selected work in this company", not lost work.
export const assignmentChanges = pgTable("assignment_changes", {
  companyId: uuid("company_id").notNull(),
  slot: integer("slot").notNull(),
  hints: jsonb("hints").notNull(),
  queuedAt: timestamp("queued_at", { withTimezone: true }).notNull().defaultNow(),
}, t => ({ pk: primaryKey({ columns: [t.companyId, t.slot] }),
  oldest: index("assignment_changes_oldest_idx").on(t.companyId, t.queuedAt, t.slot) }));

export const assignmentRecovery = pgTable("assignment_recovery", {
  companyId: uuid("company_id").notNull(),
  issueId: uuid("issue_id").notNull(),
  agentId: uuid("agent_id").notNull(),
  state: text("state").notNull(),
  dueAt: timestamp("due_at", { withTimezone: true }).notNull(),
}, t => ({ pk: primaryKey({ columns: [t.companyId, t.issueId] }),
  due: index("assignment_recovery_due_idx").on(t.companyId, t.dueAt, t.issueId) }));

// Only process/lease metadata. The work and every acknowledgement are scoped
// by both company and issue. A boot marker expires independently of its lanes.
export const assignmentOwner = pgTable("assignment_owner", {
  name: text("name").primaryKey(),
  holder: uuid("holder").notNull(),
  generation: bigint("generation", { mode: "bigint" }).notNull(),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
});
