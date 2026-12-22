import { sql } from "drizzle-orm";
import { check, index, integer, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { agents } from "./agents.js";
import { companies } from "./companies.js";
import { issueComments } from "./issue_comments.js";
import { primaryAgentLinks } from "./primary_agent_links.js";

/**
 * One message over a primary agent link, on one server: the outbox of what this half sent and the receipt of what
 * it received. The text lives only in the thread's comment; this row keeps its hash, to refuse a reused id with
 * other text. One message id makes one row per half and direction.
 *
 * An outbound row binds to the two stop generations (this half's and the other half's) it was accepted on, and
 * is sent only while both are still the confirmed ones. An inbound row carries the wake its primary agent is
 * owed, so a wake lost between the delivery and its request is asked again with the same receipt.
 */
export const primaryAgentLinkMessages = pgTable("primary_agent_link_messages", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  linkId: uuid("link_id").notNull().references(() => primaryAgentLinks.id, { onDelete: "cascade" }),
  direction: text("direction").$type<"outbound" | "inbound">().notNull(),
  messageId: uuid("message_id").notNull(),
  inReplyToMessageId: uuid("in_reply_to_message_id"),
  bodySha256: text("body_sha256").notNull(),
  commentId: uuid("comment_id").references(() => issueComments.id, { onDelete: "set null" }),
  state: text("state").notNull(),
  reason: text("reason"),
  /** Outbound: the generations of this half and of the other half the message was accepted on. */
  localGeneration: integer("local_generation"),
  peerGeneration: integer("peer_generation"),
  sourceTaskId: uuid("source_task_id"),
  sourceRunId: uuid("source_run_id"),
  senderAgentId: uuid("sender_agent_id").references(() => agents.id, { onDelete: "set null" }),
  attempts: integer("attempts").notNull().default(0),
  nextAttemptAt: timestamp("next_attempt_at", { withTimezone: true }),
  lastAttemptAt: timestamp("last_attempt_at", { withTimezone: true }),
  /** Outbound: set while an attempt is with the transport, so a lost answer stays "unknown", never "not sent". */
  inFlightAt: timestamp("in_flight_at", { withTimezone: true }),
  deadlineAt: timestamp("deadline_at", { withTimezone: true }),
  /** Inbound: the wake owed to the receiving primary agent, and its durable request once asked. */
  wakeState: text("wake_state"),
  wakeRequestId: uuid("wake_request_id"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  settledAt: timestamp("settled_at", { withTimezone: true }),
}, (table) => ({
  messageUq: uniqueIndex("primary_agent_link_messages_message_uq").on(table.linkId, table.direction, table.messageId),
  companyLinkCreatedIdx: index("primary_agent_link_messages_company_link_created_idx")
    .on(table.companyId, table.linkId, table.createdAt),
  outboxIdx: index("primary_agent_link_messages_outbox_idx")
    .on(table.companyId, table.nextAttemptAt).where(sql`${table.state} = 'not_confirmed'`),
  pendingWakeIdx: index("primary_agent_link_messages_pending_wake_idx")
    .on(table.companyId, table.createdAt).where(sql`${table.wakeState} = 'pending'`),
  directionCheck: check("primary_agent_link_messages_direction_check", sql`${table.direction} in ('outbound', 'inbound')`),
  stateCheck: check(
    "primary_agent_link_messages_state_check",
    sql`${table.state} in ('not_confirmed', 'delivered', 'refused', 'cancelled', 'undelivered')`,
  ),
  wakeStateCheck: check(
    "primary_agent_link_messages_wake_state_check",
    sql`${table.wakeState} is null or ${table.wakeState} in ('pending', 'requested', 'skipped')`,
  ),
}));
