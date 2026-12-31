import { sql } from "drizzle-orm";
import { boolean, index, jsonb, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";

const time = (name: string) => timestamp(name, { withTimezone: true });

export type PersonLinkState = "started" | "visiting" | "bound" | "preview" | "waiting" | "decided" | "confirmed" | "linked" | "failed" | "ended";
export type PersonLinkSelection = { local: string; remote: string; reason?: string; linkId?: string; claimId?: string };

// A round can contain several steps. The later server assigns the shared link ID;
// neither a round ID nor an address identifies a link for a peer operation.
export const personLinks = pgTable("person_links", {
  step: uuid("step").primaryKey().defaultRandom(),
  round: uuid("round"),
  id: uuid("id").unique(),
  deciding: boolean("deciding").notNull(),
  userId: text("user_id").notNull(),
  sessionId: text("session_id"),
  peer: text("peer").notNull(),
  otherId: text("other_id"),
  otherName: text("other_name"),
  otherEmail: text("other_email"),
  state: text("state").$type<PersonLinkState>().notNull(),
  reason: text("reason"),
  cookieHash: text("cookie_hash"),
  challenge: text("challenge"),
  codeHash: text("code_hash"),
  companies: jsonb("companies").$type<string[]>().notNull().default([]),
  selection: jsonb("selection").$type<PersonLinkSelection[]>().notNull().default([]),
  pending: text("pending").$type<"unlink" | "cancel" | null>(),
  createdAt: time("created_at").notNull().defaultNow(),
  deadline: time("deadline").notNull(),
  dueAt: time("due_at"),
  updatedAt: time("updated_at").notNull().defaultNow(),
}, t => ({
  round: uniqueIndex("person_links_round_peer").on(t.round, t.peer),
  local: uniqueIndex("person_links_local").on(t.userId, t.peer)
    .where(sql`${t.state} in ('waiting','decided','confirmed','linked')`),
  remote: uniqueIndex("person_links_remote").on(t.peer, t.otherId)
    .where(sql`${t.state} in ('waiting','decided','confirmed','linked')`),
  recovery: index("person_links_recovery").on(t.dueAt),
  owner: index("person_links_owner").on(t.userId, t.createdAt),
}));

export const personLinkAudit = pgTable("person_link_audit", {
  event: uuid("event").primaryKey().defaultRandom(),
  step: uuid("step"),
  id: uuid("id"),
  userId: text("user_id"),
  peerHash: text("peer_hash"),
  // Never a session ID: the press and its local dismissal use a scoped digest.
  sessionHash: text("session_hash"),
  keyId: text("key_id"),
  actor: text("actor").notNull(),
  state: text("state").notNull(),
  at: time("at").notNull().defaultNow(),
}, t => ({ byPerson: index("person_link_audit_owner").on(t.userId, t.at) }));

export const personLinkSigningKeys = pgTable("person_link_signing_keys", {
  slot: text("slot").primaryKey(),
  keyId: text("key_id").notNull().unique(),
  publicJwk: jsonb("public_jwk").$type<Record<string, unknown>>().notNull(),
  privateKeyMaterial: jsonb("private_key_material").$type<Record<string, unknown>>().notNull(),
  createdAt: time("created_at").notNull().defaultNow(),
});

export const personLinkPins = pgTable("person_link_pins", {
  peer: text("peer").primaryKey(),
  publicJwk: jsonb("public_jwk").$type<Record<string, unknown>>().notNull(),
  successor: jsonb("successor").$type<Record<string, unknown>>(),
  changedAt: time("changed_at"),
  keyId: text("key_id").notNull(),
  createdAt: time("created_at").notNull().defaultNow(),
});

export const personLinkReceipts = pgTable("person_link_receipts", {
  nonce: uuid("nonce").primaryKey(),
  expiresAt: time("expires_at").notNull(),
}, t => ({ expiry: index("person_link_receipts_expiry").on(t.expiresAt) }));
