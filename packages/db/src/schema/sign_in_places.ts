import { index, integer, pgTable, text, timestamp, unique, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { authUsers } from "./auth.js";
import { companies } from "./companies.js";

// One row per account, independent of place expiry. Only accounts present at upgrade have older sessions.
export const signInHistory = pgTable("sign_in_history", {
  userId: text("user_id").primaryKey().references(() => authUsers.id, { onDelete: "cascade" }),
  legacyBefore: timestamp("legacy_before", { withTimezone: true }),
});

/** A known network address or the hash of a random browser mark. */
export const signInPlaces = pgTable("sign_in_places", {
  id: uuid("id").primaryKey().defaultRandom(),
  userId: text("user_id").notNull().references(() => authUsers.id, { onDelete: "cascade" }),
  kind: text("kind").$type<"address" | "browser">().notNull(),
  value: text("value").notNull(),
  lastUsedAt: timestamp("last_used_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  userKindValueUq: uniqueIndex("sign_in_places_user_kind_value_uq").on(table.userId, table.kind, table.value),
}));

/** One card per company, account, address (including unknown) and kind of browser. */
export const signInNotices = pgTable("sign_in_notices", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  userId: text("user_id").notNull().references(() => authUsers.id, { onDelete: "cascade" }),
  accountName: text("account_name").notNull(),
  address: text("address"),
  browser: text("browser").notNull(),
  count: integer("count").notNull().default(1),
  lastSignInAt: timestamp("last_sign_in_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  group: unique("sign_in_notices_group_uq").on(table.companyId, table.userId, table.address, table.browser).nullsNotDistinct(),
  userTime: index("sign_in_notices_user_time_idx").on(table.userId, table.lastSignInAt),
  companyTime: index("sign_in_notices_company_time_idx").on(table.companyId, table.lastSignInAt),
}));
