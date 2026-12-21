import { sql } from "drizzle-orm";
import { check, index, integer, jsonb, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { primaryAgentLinks } from "./primary_agent_links.js";

export type PrimaryAgentLinkActDirection = "outbound" | "inbound";
export type PrimaryAgentLinkActRowState = "in_progress" | "settled" | "outcome_unknown" | "not_executed";

/**
 * The receipt of one act over a primary agent link, on each server: one row per link, direction and act id. The act's
 * identity is the link, the act id and the hash of its request; the same id with another request is refused. A receipt
 * holds the status and the projection the act settled with, never a request or an answer body, and it is kept for a
 * bounded time (`expires_at`). Past it the receipt is expired, and it is purged at server start, every hour and at the
 * half's next act; the act's audit row stays.
 */
export const primaryAgentLinkActs = pgTable("primary_agent_link_acts", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  linkId: uuid("link_id").notNull().references(() => primaryAgentLinks.id, { onDelete: "cascade" }),
  direction: text("direction").$type<PrimaryAgentLinkActDirection>().notNull(),
  actId: uuid("act_id").notNull(),
  /** SHA-256 of the canonical operation and arguments: the same act id with another request is a conflict. */
  requestSha256: text("request_sha256").notNull(),
  /** The operation's listed name, or `unlisted` for an operation that is not on this server's list. */
  operation: text("operation").notNull(),
  state: text("state").$type<PrimaryAgentLinkActRowState>().notNull(),
  /** The status of the call the receiving server ran, or of the act's refusal there. */
  httpStatus: integer("http_status"),
  /** The projection the act settled with, or a refusal's code and reason: never a whole record. */
  projection: jsonb("projection").$type<Record<string, unknown>>(),
  answerBytes: integer("answer_bytes"),
  /** The agent the operation named, in the receiving company. */
  targetAgentId: uuid("target_agent_id"),
  /** The local primary agent that sent it (outbound) or ran it (inbound). */
  agentId: uuid("agent_id"),
  /** Outbound only: the run and the task that sent it. */
  sourceRunId: uuid("source_run_id"),
  sourceTaskId: uuid("source_task_id"),
  localGeneration: integer("local_generation").notNull(),
  peerGeneration: integer("peer_generation"),
  attempts: integer("attempts").notNull().default(0),
  /** Outbound only: status queries asked since the last unanswered attempt, and when the next one is due. */
  statusQueries: integer("status_queries").notNull().default(0),
  nextStatusAt: timestamp("next_status_at", { withTimezone: true }),
  lastAttemptAt: timestamp("last_attempt_at", { withTimezone: true }),
  settledAt: timestamp("settled_at", { withTimezone: true }),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  identityUq: uniqueIndex("primary_agent_link_acts_identity_uq").on(table.linkId, table.direction, table.actId),
  companyLinkCreatedIdx: index("primary_agent_link_acts_company_link_created_idx").on(table.companyId, table.linkId, table.createdAt),
  expiresIdx: index("primary_agent_link_acts_expires_idx").on(table.expiresAt),
  directionCheck: check("primary_agent_link_acts_direction_check", sql`${table.direction} in ('outbound', 'inbound')`),
  stateCheck: check("primary_agent_link_acts_state_check", sql`${table.state} in ('in_progress', 'settled', 'outcome_unknown', 'not_executed')`),
}));
