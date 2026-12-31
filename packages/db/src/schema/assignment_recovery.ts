import { bigint, index, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";

// No foreign keys on the inbox: a writer must not take a lock on the other
// end of a dependency. The owner resolves identifiers against committed rows.
export const assignmentChanges = pgTable("assignment_changes", {
  id: bigint("id", { mode: "bigint" }).primaryKey().generatedAlwaysAsIdentity(),
  companyId: uuid("company_id").notNull(),
  issueId: uuid("issue_id"),
  runId: uuid("run_id"),
  agentId: uuid("agent_id"),
  approvalId: uuid("approval_id"),
});

export const assignmentRecovery = pgTable("assignment_recovery", {
  issueId: uuid("issue_id").primaryKey(),
  companyId: uuid("company_id").notNull(),
  agentId: uuid("agent_id").notNull(),
  state: text("state").notNull(),
  dueAt: timestamp("due_at", { withTimezone: true }).notNull(),
}, t => ({ due: index("assignment_recovery_due_idx").on(t.dueAt, t.issueId) }));

export const assignmentOwner = pgTable("assignment_owner", {
  name: text("name").primaryKey(),
  holder: uuid("holder").notNull(),
  generation: bigint("generation", { mode: "bigint" }).notNull(),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
});
