import { sql } from "drizzle-orm";
import { index, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

// A null checkAt is a settled receipt. Historical task and run ids must
// survive deletion, or deleting a task could buy more company hours.
export const sandboxPrograms = pgTable("sandbox_programs", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  issueId: uuid("issue_id").notNull(),
  agentId: uuid("agent_id").notNull(),
  runId: uuid("run_id").notNull(),
  environmentId: uuid("environment_id").notNull(),
  workspaceId: uuid("workspace_id").notNull(),
  provider: text("provider").notNull(),
  providerLeaseId: text("provider_lease_id").notNull(),
  pluginId: text("plugin_id").notNull(),
  name: text("name").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  deadline: timestamp("deadline", { withTimezone: true }).notNull(),
  heldFrom: timestamp("held_from", { withTimezone: true }),
  releasedAt: timestamp("released_at", { withTimezone: true }),
  checkAt: timestamp("check_at", { withTimezone: true }),
  claim: uuid("claim"),
  outcome: text("outcome"),
}, table => ({
  due: index("sandbox_programs_due_idx").on(table.checkAt).where(sql`${table.checkAt} is not null`),
  owner: index("sandbox_programs_owner_idx").on(table.companyId, table.agentId).where(sql`${table.checkAt} is not null`),
  task: uniqueIndex("sandbox_programs_task_name_idx").on(table.companyId, table.issueId, table.name).where(sql`${table.checkAt} is not null`),
  meter: index("sandbox_programs_meter_idx").on(table.companyId, table.heldFrom).where(sql`${table.heldFrom} is not null`),
}));
