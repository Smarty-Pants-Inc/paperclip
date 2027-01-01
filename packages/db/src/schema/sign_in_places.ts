import { index, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { authUsers } from "./auth.js";

/**
 * Where an account has been signed in from. A session row goes when somebody signs out, so what an account knows is kept here.
 * `address` is an IP address; `browser` is the hash of the mark a browser gets at its first sign-in; `user_agent` is the md5 of
 * the user agent of a session that is older than those marks.
 */
export const signInPlaces = pgTable("sign_in_places", {
  id: uuid("id").primaryKey().defaultRandom(),
  userId: text("user_id").notNull().references(() => authUsers.id, { onDelete: "cascade" }),
  kind: text("kind").$type<"address" | "browser" | "user_agent">().notNull(),
  value: text("value").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  userKindValueUq: uniqueIndex("sign_in_places_user_kind_value_uq").on(table.userId, table.kind, table.value),
}));

/** A sign-in from a new place, shown in the Inbox of the person and of their organizations' owners and admins. */
export const signInNotices = pgTable("sign_in_notices", {
  id: uuid("id").primaryKey().defaultRandom(),
  userId: text("user_id").notNull().references(() => authUsers.id, { onDelete: "cascade" }),
  /** Null when this server cannot see the visitor's real address. */
  address: text("address"),
  browser: text("browser").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  userCreatedIdx: index("sign_in_notices_user_created_idx").on(table.userId, table.createdAt),
}));
