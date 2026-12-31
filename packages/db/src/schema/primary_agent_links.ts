import { sql } from "drizzle-orm";
import { check, index, integer, jsonb, pgTable, text, timestamp, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { agents } from "./agents.js";
import { companies } from "./companies.js";
import { issues } from "./issues.js";
import { primaryAgentAccountLinks } from "./primary_agent_account_links.js";

export type PrimaryAgentLinkEndedReason = "membership_ended" | "primary_agent_replaced";
export type PrimaryAgentLinkMadeByKind = "admin" | "person";
/** One key of the other company that a half trusts for acts: its id, its public key's thumbprint, and how it came to be trusted. */
export type PrimaryAgentLinkTrustedKey = {
  kid: string;
  /** RFC 7638 SHA-256 thumbprint of the public key: a key id that later names another key is not trusted. */
  thumbprint: string;
  via: "make" | "reissue" | "first_pairing" | "succession";
  /** For a succession: the trusted key whose signed statement named this one. */
  vouchedBy: string | null;
  at: string;
};
export type PrimaryAgentLinkPeerRefusal = "stopped" | "paused";

/**
 * One half of a link: the standing permission for one person's primary agent in this company to message that same
 * person's primary agent in another company, on this server or another one. Each of the two companies keeps its own
 * half, and each half governs both directions at its own end. No secret is stored here: the other server is trusted
 * through its published company key set, read from `peer_server`.
 *
 * Stored stops live here (the person's own Stop, an instance admin's stop, a recorded end). The company setting and
 * the server's kill switch are read live at every call and are never written onto a half.
 */
export const primaryAgentLinks = pgTable("primary_agent_links", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  userId: text("user_id").notNull(),
  primaryAgentId: uuid("primary_agent_id").references(() => agents.id, { onDelete: "set null" }),
  peerServer: text("peer_server").notNull(),
  peerCompanyId: uuid("peer_company_id").notNull(),
  peerUserId: text("peer_user_id").notNull(),
  peerCompanyLabel: text("peer_company_label"),
  checkedAt: timestamp("checked_at", { withTimezone: true }).notNull(),
  localIssuer: text("local_issuer").notNull(),
  madeByUserId: text("made_by_user_id"),
  madeByKind: text("made_by_kind").$type<PrimaryAgentLinkMadeByKind>().notNull().default("admin"),
  accountLinkId: uuid("account_link_id").references(() => primaryAgentAccountLinks.id, { onDelete: "set null" }),
  madeAt: timestamp("made_at", { withTimezone: true }).notNull().defaultNow(),
  personStoppedAt: timestamp("person_stopped_at", { withTimezone: true }),
  adminStoppedAt: timestamp("admin_stopped_at", { withTimezone: true }),
  adminStoppedByUserId: text("admin_stopped_by_user_id"),
  endedAt: timestamp("ended_at", { withTimezone: true }),
  endedReason: text("ended_reason").$type<PrimaryAgentLinkEndedReason>(),
  peerConfirmedAt: timestamp("peer_confirmed_at", { withTimezone: true }),
  peerRefusal: text("peer_refusal").$type<PrimaryAgentLinkPeerRefusal>(),
  peerRefusalAt: timestamp("peer_refusal_at", { withTimezone: true }),
  reissueNeededAt: timestamp("reissue_needed_at", { withTimezone: true }),
  reissueReason: text("reissue_reason"),
  /**
   * Advanced on every stop, end, restart, re-bind and switch change that touches this half. Work queued for
   * the link binds to this and to `peer_generation` when it is accepted, and is sent only while both still
   * match the confirmed generations (`confirmed_generation` = `stop_generation`).
   */
  stopGeneration: integer("stop_generation").notNull().default(0),
  /** The other half's generation, as it last stated in a signed `hello` or `stop` (never lowered). */
  peerGeneration: integer("peer_generation"),
  /** This half's generation when both halves last confirmed their generations in a signed `hello` exchange. */
  confirmedGeneration: integer("confirmed_generation"),
  /**
   * The exchange's own events, kept as state on the half and never as audit rows: how many times the two
   * generations were confirmed, refused by the other half, refused here, or found to need a re-issue, and the
   * last time and generations of each. The audit holds only acts by people and admins and the recorded ends.
   */
  confirmCount: integer("confirm_count").notNull().default(0),
  lastConfirmedAt: timestamp("last_confirmed_at", { withTimezone: true }),
  peerRefusalCount: integer("peer_refusal_count").notNull().default(0),
  peerRefusalGeneration: integer("peer_refusal_generation"),
  inboundRefusalCount: integer("inbound_refusal_count").notNull().default(0),
  lastInboundRefusalAt: timestamp("last_inbound_refusal_at", { withTimezone: true }),
  lastInboundRefusalReason: text("last_inbound_refusal_reason"),
  lastInboundRefusalGeneration: integer("last_inbound_refusal_generation"),
  lastInboundRefusalPeerGeneration: integer("last_inbound_refusal_peer_generation"),
  reissueNeededCount: integer("reissue_needed_count").notNull().default(0),
  /** The other half's refusals of this half's statements in a row; the second marks the half "needs re-issue". */
  assertionRefusalCount: integer("assertion_refusal_count").notNull().default(0),
  threadIssueId: uuid("thread_issue_id").references(() => issues.id, { onDelete: "set null" }),
  /**
   * The other company's link keys this half trusts for acts: those read at a re-issue, or once the other server confirmed
   * the first `hello` of a make or a remake (or, when they could not be read, the key of the first statement verified
   * after it), and those a statement signed by a key
   * already trusted named by thumbprint. Null until the first trust decision is recorded. Elapsed time never adds one.
   */
  trustedKeys: jsonb("trusted_keys").$type<PrimaryAgentLinkTrustedKey[]>(),
  trustRecordedAt: timestamp("trust_recorded_at", { withTimezone: true }),
  /** Set when an act came signed with a key that has no trusted path: acts wait for an instance admin's re-issue. */
  actsReissueNeededAt: timestamp("acts_reissue_needed_at", { withTimezone: true }),
  /** The exchange kinds the other server listed in its last confirming answer to this half's `hello`. */
  peerKinds: jsonb("peer_kinds").$type<string[]>(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  personPeerCompanyUq: uniqueIndex("primary_agent_links_person_peer_company_uq")
    .on(table.companyId, table.userId, table.peerServer, table.peerCompanyId),
  peerLoginUq: uniqueIndex("primary_agent_links_peer_login_uq")
    .on(table.companyId, table.peerServer, table.peerCompanyId, table.peerUserId),
  threadUq: uniqueIndex("primary_agent_links_thread_uq").on(table.threadIssueId),
  companyPersonIdx: index("primary_agent_links_company_person_idx").on(table.companyId, table.userId),
  endedReasonCheck: check(
    "primary_agent_links_ended_reason_check",
    sql`${table.endedReason} is null or ${table.endedReason} in ('membership_ended', 'primary_agent_replaced')`,
  ),
  peerRefusalCheck: check(
    "primary_agent_links_peer_refusal_check",
    sql`${table.peerRefusal} is null or ${table.peerRefusal} in ('stopped', 'paused')`,
  ),
  madeByKindCheck: check(
    "primary_agent_links_made_by_kind_check",
    sql`${table.madeByKind} in ('admin', 'person')`,
  ),
}));

/**
 * Append-only record of what happened on each half: made, stopped, restarted, confirmed by the other server, and (with
 * messages) what was sent and received. It has no column for message text, a key or a signed statement.
 */
export const primaryAgentLinkAuditEvents = pgTable("primary_agent_link_audit_events", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  linkId: uuid("link_id").references(() => primaryAgentLinks.id, { onDelete: "set null" }),
  event: text("event").notNull(),
  direction: text("direction").$type<"outbound" | "inbound">(),
  userId: text("user_id"),
  primaryAgentId: uuid("primary_agent_id"),
  messageId: uuid("message_id"),
  inReplyToMessageId: uuid("in_reply_to_message_id"),
  result: text("result"),
  reason: text("reason"),
  /** An id the other server named in its answer, kept apart from this server's own `message_id`. */
  claimedMessageId: uuid("claimed_message_id"),
  wakeRequestId: uuid("wake_request_id"),
  stopKind: text("stop_kind"),
  /**
   * For an act: its id on both servers; the operation's listed name, or `unlisted` for an operation that is not on this
   * server's list; the status it settled with and its answer's size.
   */
  actId: uuid("act_id"),
  operation: text("operation"),
  httpStatus: integer("http_status"),
  sizeBytes: integer("size_bytes"),
  /** On the sending server: the run and the task that sent the act. */
  runId: uuid("run_id"),
  taskId: uuid("task_id"),
  /** On the receiving server: who the act came from, built only from this half's own stored fields. */
  originLabel: text("origin_label"),
  /** For an act: the hash of its request, the attempt (`run` or `status`) and when it settled; kept for the audit's life. */
  requestSha256: text("request_sha256"),
  attempt: text("attempt"),
  settledAt: timestamp("settled_at", { withTimezone: true }),
  /** On the sending server: the person's chat message that started the run that sent the act. */
  originCommentId: uuid("origin_comment_id"),
  /** The two generations the event was decided on: this half's and the other half's. */
  localGeneration: integer("local_generation"),
  peerGeneration: integer("peer_generation"),
  actorType: text("actor_type").$type<"user" | "agent" | "system">().notNull(),
  actorId: text("actor_id").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  companyLinkCreatedIdx: index("primary_agent_link_audit_events_company_link_created_idx")
    .on(table.companyId, table.linkId, table.createdAt),
  // One settlement per link, direction and message; attempts are separate `message_attempt` rows.
  settlementUq: uniqueIndex("primary_agent_link_audit_events_settlement_uq")
    .on(table.linkId, table.direction, table.messageId)
    .where(sql`${table.messageId} is not null and ${table.event} in ('message_sent', 'message_received')`),
  directionCheck: check(
    "primary_agent_link_audit_events_direction_check",
    sql`${table.direction} is null or ${table.direction} in ('outbound', 'inbound')`,
  ),
}));

export type PrimaryAgentLinkSigningKeyStatus = "next" | "active" | "retiring" | "retired";

/**
 * The link-only signing keys of a company: the same shape, encryption and rotation as the company's workload
 * identity keys, but a separate set, published at its own path. A link statement is never signed with the key
 * that signs connection tokens for clouds, and a connection token never verifies as a link statement.
 */
export const primaryAgentLinkSigningKeys = pgTable("primary_agent_link_signing_keys", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  keyId: text("key_id").notNull(),
  algorithm: text("algorithm").$type<"ES256">().notNull(),
  publicJwk: jsonb("public_jwk").$type<Record<string, unknown>>().notNull(),
  privateKeyMaterial: jsonb("private_key_material").$type<Record<string, unknown>>().notNull(),
  status: text("status").$type<PrimaryAgentLinkSigningKeyStatus>().notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  statusChangedAt: timestamp("status_changed_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  companyKeyUq: uniqueIndex("primary_agent_link_signing_keys_company_key_uq").on(table.companyId, table.keyId),
  oneActiveUq: uniqueIndex("primary_agent_link_signing_keys_one_active_uq")
    .on(table.companyId).where(sql`${table.status} = 'active'`),
  oneNextUq: uniqueIndex("primary_agent_link_signing_keys_one_next_uq")
    .on(table.companyId).where(sql`${table.status} = 'next'`),
  algorithmCheck: check("primary_agent_link_signing_keys_algorithm_check", sql`${table.algorithm} = 'ES256'`),
  statusCheck: check(
    "primary_agent_link_signing_keys_status_check",
    sql`${table.status} in ('next', 'active', 'retiring', 'retired')`,
  ),
}));

/**
 * Replay keys for accepted `hello`, `stop` and `act` statements. The jti field holds kind, generation and an id
 * digest. A newer stop can cover older `hello` and `stop` keys through their expiry, across restarts and server
 * processes. Acts are kept in their own group (`kind`).
 */
export const primaryAgentLinkSeenStatements = pgTable("primary_agent_link_seen_statements", {
  id: uuid("id").primaryKey().defaultRandom(),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  linkId: uuid("link_id").notNull().references(() => primaryAgentLinks.id, { onDelete: "cascade" }),
  jti: text("jti").notNull(),
  /** `act` for an act's statement; null for `hello` and `stop`. Each group has its own cap per half. */
  kind: text("kind"),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  linkJtiUq: uniqueIndex("primary_agent_link_seen_statements_link_jti_uq").on(table.linkId, table.jti),
  expiresIdx: index("primary_agent_link_seen_statements_expires_idx").on(table.expiresAt),
}));
