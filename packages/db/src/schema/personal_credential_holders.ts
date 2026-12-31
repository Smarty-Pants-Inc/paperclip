import { pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * Ours. Everyone who ever held a person-owned credential in a company: a user-scope secret, a user-kind connection
 * grant, or a place in the audience of an organization grant limited to named people. Database triggers on those three
 * tables fill it in the writing transaction, for every insert and every delete (cascades included), so a credential
 * removed later still names its holder. Rows are only added, a removal sets last_removed_at, and they go with their
 * company (ON DELETE cascade).
 */
export const personalCredentialHolders = pgTable("personal_credential_holders", {
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  userId: text("user_id").notNull(),
  firstSeenAt: timestamp("first_seen_at", { withTimezone: true }).notNull().defaultNow(),
  lastRemovedAt: timestamp("last_removed_at", { withTimezone: true }),
}, t => [
  primaryKey({ columns: [t.companyId, t.userId], name: "personal_credential_holders_pk" }),
]);
