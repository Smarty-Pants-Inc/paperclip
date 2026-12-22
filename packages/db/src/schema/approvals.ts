import { sql } from "drizzle-orm";
import { pgTable, uuid, text, timestamp, jsonb, index, boolean } from "drizzle-orm/pg-core";
import { heartbeatRuns } from "./heartbeat_runs.js";
import { companies } from "./companies.js";
import { agents } from "./agents.js";

export const approvals = pgTable(
  "approvals",
  {
    id: uuid("id").primaryKey().defaultRandom(),
    companyId: uuid("company_id").notNull().references(() => companies.id),
    type: text("type").notNull(),
    requestedByAgentId: uuid("requested_by_agent_id").references(() => agents.id),
    requestedByUserId: text("requested_by_user_id"),
    status: text("status").notNull().default("pending"),
    payload: jsonb("payload").$type<Record<string, unknown>>().notNull(),
    decisionNote: text("decision_note"),
    decidedByUserId: text("decided_by_user_id"),
    /** A person's main agent that decided this approval for them (decidedForUserId); decidedByUserId stays empty then. */
    decidedByAgentId: uuid("decided_by_agent_id").references(() => agents.id),
    decidedByRunId: uuid("decided_by_run_id").references(() => heartbeatRuns.id, { onDelete: "set null" }),
    decidedForUserId: text("decided_for_user_id"),
    /** Set by the requester when the approval is made: only the person's own click decides it. */
    ownClickRequired: boolean("own_click_required").notNull().default(false),
    /**
     * The person whose own approval this was when it was made, written once by the server then, with the state its tasks and links had
     * (server owner-answer-record.ts). Empty when it was nobody's own, or when another place made it.
     */
    recordedForUserId: text("recorded_for_user_id"),
    recordedTaskState: text("recorded_task_state"),
    decidedAt: timestamp("decided_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => ({
    pendingRetentionIdx: index("approvals_pending_retention_idx").on(table.updatedAt, table.id).where(sql`${table.status} = 'pending'`),
    companyStatusTypeIdx: index("approvals_company_status_type_idx").on(
      table.companyId,
      table.status,
      table.type,
    ),
    companyHistoryResolvedIdx: index("approvals_company_history_resolved_idx")
      .on(
        table.companyId,
        sql`date_trunc('milliseconds', coalesce(${table.decidedAt}, ${table.updatedAt}), 'UTC') desc`,
        sql`${table.id} desc`,
      )
      .where(sql`${table.status} <> 'pending'`)
      .concurrently(),
  }),
);
