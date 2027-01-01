import { index, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { issues } from "./issues.js";

/**
 * Through which of their own sign-ins a person wrote a message. Kept beside `issue_comments`, never on it: every
 * reader of a comment row reads all of its columns, and only the author (and their primary agent, in their own
 * conversation) may see this. The row holds words the server chose and times; no address, token, session id or raw
 * user agent.
 *
 * A row of kind "told" is not a message's: its `commentId` is the id of the chat itself, whose agent has been told such
 * sign-ins (rememberTold in services/comment-sign-ins.ts). It has no message, so it shows nowhere.
 */
export const issueCommentSignIns = pgTable("issue_comment_sign_ins", {
  /** No foreign key: deleting a message must never wait for this table. A row without its message shows nowhere. */
  commentId: uuid("comment_id").primaryKey(),
  issueId: uuid("issue_id").notNull().references(() => issues.id, { onDelete: "cascade" }),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  userId: text("user_id").notNull(),
  kind: text("kind").$type<"browser" | "api_key" | "connected_app" | "told">().notNull(),
  /** For example "Chrome on macOS"; null when the sign-in named no known app. */
  device: text("device"),
  /** The message's `updated_at` when these words were written. Any later one says nothing: a label may be lost, never wrong. */
  textAt: timestamp("text_at", { withTimezone: true }).notNull(),
  /** When that sign-in was made. */
  signedInAt: timestamp("signed_in_at", { withTimezone: true }).notNull(),
}, (table) => ({
  companyIdx: index("issue_comment_sign_ins_company_idx").on(table.companyId),
  issueIdx: index("issue_comment_sign_ins_issue_idx").on(table.issueId),
}));
