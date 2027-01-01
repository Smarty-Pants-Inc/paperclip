import { index, pgTable, uuid } from "drizzle-orm/pg-core";
import { activityLog } from "./activity_log.js";
import { agents } from "./agents.js";
import { companies } from "./companies.js";
import { heartbeatRuns } from "./heartbeat_runs.js";

/**
 * Ours. The agent and the run whose tool call made a plugin write an entry of the activity log (server person-decided-since.ts).
 * Kept apart from the entry: everybody in the company who may read that entry would otherwise see whose private chat it came from.
 * Never return a row of it from a route.
 */
export const activityPluginCallers = pgTable("activity_plugin_callers", {
  activityId: uuid("activity_id").primaryKey().references(() => activityLog.id, { onDelete: "cascade" }),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  agentId: uuid("agent_id").notNull().references(() => agents.id, { onDelete: "cascade" }),
  /** Empty when the call named no run of this agent. */
  runId: uuid("run_id").references(() => heartbeatRuns.id, { onDelete: "set null" }),
}, (table) => ({
  companyAgentIdx: index("activity_plugin_callers_company_agent_idx").on(table.companyId, table.agentId),
}));
