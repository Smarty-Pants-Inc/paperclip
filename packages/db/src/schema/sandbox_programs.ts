import { index, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { issues } from "./issues.js";

// Live obligations only. The originating lease can expire during an ordinary
// handoff; the allocation, workspace and assignee must all still match.
export const sandboxPrograms = pgTable("sandbox_programs", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  issueId: uuid("issue_id").notNull().references(() => issues.id, { onDelete: "cascade" }),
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
  checkAt: timestamp("check_at", { withTimezone: true }).notNull(),
  claim: uuid("claim"),
  outcome: text("outcome"),
}, table => ({
  due: index("sandbox_programs_due_idx").on(table.checkAt),
  owner: index("sandbox_programs_owner_idx").on(table.companyId, table.agentId),
  task: uniqueIndex("sandbox_programs_task_name_idx").on(table.companyId, table.issueId, table.name),
}));
