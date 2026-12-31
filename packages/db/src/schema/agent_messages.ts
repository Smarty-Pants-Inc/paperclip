import { index, integer, jsonb, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";

// A receipt, not a second copy of private text. In particular, don't take key
// locks on the sender's issue or run while holding the recipient's issue.
export const agentMessages = pgTable("agent_messages", {
  commentId: uuid("comment_id").primaryKey(),
  companyId: uuid("company_id").notNull(),
  issueId: uuid("issue_id").notNull(),
  senderAgentId: uuid("sender_agent_id").notNull(),
  senderRunId: uuid("sender_run_id"),
  senderIssueId: uuid("sender_issue_id"),
  receiverAgentId: uuid("receiver_agent_id"),
  kind: text("kind").$type<"note" | "request">().notNull(),
  state: text("state").$type<"waiting" | "read" | "answered" | "returned" | "withdrawn">().notNull(),
  reason: text("reason"),
  tries: integer("tries").notNull().default(0),
  depth: integer("depth").notNull().default(0),
  runId: uuid("run_id"),
  // The task as it was before a request reopened it. `news`: how far the sender of a returned request has heard of it.
  previous: jsonb("previous").$type<Record<string, unknown>>(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  dueAt: timestamp("due_at", { withTimezone: true }),
  delayedAt: timestamp("delayed_at", { withTimezone: true }),
}, (t) => ({
  issue: index("agent_messages_issue_state_idx").on(t.issueId, t.state),
  due: index("agent_messages_due_idx").on(t.dueAt, t.commentId),
  run: index("agent_messages_run_idx").on(t.runId, t.state),
}));
