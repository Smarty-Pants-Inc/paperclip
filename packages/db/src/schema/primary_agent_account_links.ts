import { index, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";

/**
 * One person's own account link between two companies: the record that ties both halves of a link made by the
 * signed-in person (not an instance admin). On one server both companies and both halves live here and the row
 * is already accepted; across two servers it holds the one-time claim the peer minted. No raw claim token is
 * stored, only its SHA-256 hash.
 */
export const primaryAgentAccountLinks = pgTable("primary_agent_account_links", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  userId: text("user_id").notNull(),
  peerServer: text("peer_server").notNull(),
  peerCompanyId: uuid("peer_company_id").notNull(),
  peerUserId: text("peer_user_id").notNull(),
  claimTokenHash: text("claim_token_hash").notNull(),
  claimExpiresAt: timestamp("claim_expires_at", { withTimezone: true }).notNull(),
  acceptedAt: timestamp("accepted_at", { withTimezone: true }),
  endedAt: timestamp("ended_at", { withTimezone: true }),
  endedReason: text("ended_reason"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  personPeerCompanyUq: uniqueIndex("primary_agent_account_links_person_peer_company_uq")
    .on(table.companyId, table.userId, table.peerServer, table.peerCompanyId),
  claimTokenHashIdx: index("primary_agent_account_links_claim_token_hash_idx").on(table.claimTokenHash),
}));
