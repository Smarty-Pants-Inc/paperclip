import { sql } from "drizzle-orm";
import { bigint, bigserial, check, customType, index, integer, numeric, pgTable, primaryKey, text, timestamp, unique, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { documents } from "./documents.js";
import { issueAttachments } from "./issue_attachments.js";

const bytea = customType<{ data: Buffer }>({ dataType: () => "bytea" });

/**
 * A Smart: one of Paperclip's documents with a live draft behind it. What people
 * type goes into `smart_updates`; `documents` keeps the last finished version.
 */
export const smartDocuments = pgTable("smart_documents", {
  documentId: uuid("document_id").primaryKey().references(() => documents.id, { onDelete: "cascade" }),
  companyId: uuid("company_id").notNull().references(() => companies.id, { onDelete: "cascade" }),
  /** How the draft is stored. Raised only by a migration; a service that doesn't know the number doesn't open the document. */
  storageVersion: integer("storage_version").notNull().default(1),
  /** Who may write the first content: null, "granted" to one connection, or "done". */
  seedState: text("seed_state").$type<"granted" | "done">(),
  seedConnectionId: uuid("seed_connection_id"),
  createdByUserId: text("created_by_user_id"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  companyIdx: index("smart_documents_company_idx").on(table.companyId),
}));

/** Every saved edit, in order, with who made it. This is the draft; everything else is made from it. */
export const smartUpdates = pgTable("smart_updates", {
  seq: bigserial("seq", { mode: "bigint" }).primaryKey(),
  documentId: uuid("document_id").notNull().references(() => smartDocuments.documentId, { onDelete: "cascade" }),
  /** The Yjs document within the Smart: its page, or its root with the comments. */
  part: text("part").notNull(),
  update: bytea("update").notNull(),
  sha256: bytea("sha256").notNull(),
  actorUserId: text("actor_user_id").notNull(),
  connectionId: uuid("connection_id").notNull(),
  opId: text("op_id").notNull(),
  yjsClientIds: numeric("yjs_client_ids").array().notNull(),
  byteSize: integer("byte_size").notNull(),
  receivedAt: timestamp("received_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  onceUq: unique("smart_updates_once_uq").on(table.documentId, table.part, table.sha256),
  partSeqIdx: index("smart_updates_part_seq_idx").on(table.documentId, table.part, table.seq),
}));

/** The newest whole copy of each part, made from the edits up to `upto_seq`: a shortcut for opening, never the only copy. */
export const smartSnapshots = pgTable("smart_snapshots", {
  documentId: uuid("document_id").notNull().references(() => smartDocuments.documentId, { onDelete: "cascade" }),
  part: text("part").notNull(),
  state: bytea("state").notNull(),
  uptoSeq: bigint("upto_seq", { mode: "bigint" }).notNull(),
  byteSize: integer("byte_size").notNull(),
  structs: integer("structs"),
  /** What the copy holds, by author, and its deletions alone: enough to tell what somebody lacks without reading the copy. */
  sv: bytea("sv").notNull(),
  deletes: bytea("deletes").notNull(),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  pk: primaryKey({ name: "smart_snapshots_pk", columns: [table.documentId, table.part] }),
}));

/** The editor's name for a picture, and the attachment of the task that holds it. */
export const smartFiles = pgTable("smart_files", {
  documentId: uuid("document_id").notNull().references(() => smartDocuments.documentId, { onDelete: "cascade" }),
  key: text("key").notNull(),
  attachmentId: uuid("attachment_id").notNull().references(() => issueAttachments.id, { onDelete: "cascade" }),
  createdByUserId: text("created_by_user_id"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  pk: primaryKey({ name: "smart_files_pk", columns: [table.documentId, table.key] }),
  attachmentIdx: index("smart_files_attachment_idx").on(table.attachmentId),
}));

/**
 * The right to write drafts, for the whole server: one row, one holder at a time.
 * It runs out by the database's clock, and `fence` rises with each new holder, so
 * a late write of the one before is refused.
 */
export const smartWriter = pgTable("smart_writer", {
  id: integer("id").primaryKey().default(1),
  holder: uuid("holder"),
  fence: bigint("fence", { mode: "bigint" }).notNull().default(sql`0`),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  oneRow: check("smart_writer_one_row", sql`${table.id} = 1`),
}));
