import { sql } from "drizzle-orm";
import { bigint, bigserial, check, customType, index, integer, jsonb, numeric, pgSequence, pgTable, primaryKey, text, timestamp, unique, uniqueIndex, uuid } from "drizzle-orm/pg-core";
import { companies } from "./companies.js";
import { documentRevisions } from "./document_revisions.js";
import { documents } from "./documents.js";
import { issueAttachments } from "./issue_attachments.js";

const bytea = customType<{ data: Buffer }>({ dataType: () => "bytea" });

/** By the id of a comment's thread: each piece of its words, in order, as the characters from and to in the text. */
export type SmartMarks = Record<string, [number, number][]>;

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
  /** The page's last edit that a finished version was made of, or that turned out to change no word. */
  finishedSeq: bigint("finished_seq", { mode: "bigint" }).notNull().default(sql`0`),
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
  /** Who made it: a person, or an agent. Neither, if a plugin did: Paperclip's own documents name nobody then. */
  actorUserId: text("actor_user_id"),
  actorAgentId: uuid("actor_agent_id"),
  connectionId: uuid("connection_id").notNull(),
  opId: text("op_id").notNull(),
  yjsClientIds: numeric("yjs_client_ids").array().notNull(),
  byteSize: integer("byte_size").notNull(),
  receivedAt: timestamp("received_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  onceUq: unique("smart_updates_once_uq").on(table.documentId, table.part, table.sha256),
  partSeqIdx: index("smart_updates_part_seq_idx").on(table.documentId, table.part, table.seq),
  notBoth: check("smart_updates_not_both", sql`num_nonnulls(${table.actorUserId}, ${table.actorAgentId}) <= 1`),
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

/**
 * Numbers the messages that say that somebody's rights may have changed. They are sent by a trigger on each table that
 * the answer to `GET /api/smarts/:id/may` is read from (migration "smart_rights"), so that no writer can forget to.
 */
export const smartRightsChanges = pgSequence("smart_rights_changes");

/**
 * A finished version: the draft up to one edit, as a whole copy and as text. The
 * documents' process writes it with `body`; Paperclip's server then saves that
 * text like any other write of a document and notes the revision.
 */
export const smartVersions = pgTable("smart_versions", {
  id: uuid("id").primaryKey().defaultRandom(),
  documentId: uuid("document_id").notNull().references(() => smartDocuments.documentId, { onDelete: "cascade" }),
  uptoSeq: bigint("upto_seq", { mode: "bigint" }).notNull(),
  title: text("title").notNull(),
  /** Null once it's saved: the revision has it. */
  body: text("body"),
  /** Where in the text the words lie that have a comment: from and to, by comment; nowhere if they had its mark and don't any more. Null if the version is from before this was noted. */
  marks: jsonb("marks").$type<SmartMarks>(),
  state: bytea("state").notNull(),
  /** Whose version it is: the last person's who typed, or an agent's in one of its runs. */
  byUserId: text("by_user_id"),
  byAgentId: uuid("by_agent_id"),
  /** No foreign key: the server may hold the run's row while it waits for the documents' process to write this one. */
  byRunId: uuid("by_run_id"),
  /** The agent's call that made it, so that the same call sent again finds it. */
  callId: text("call_id"),
  revisionId: uuid("revision_id").references(() => documentRevisions.id, { onDelete: "cascade" }),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  /** One of what people typed up to an edit. An agent's own version may end at the same one: it holds only its change. */
  onceUq: uniqueIndex("smart_versions_once_uq").on(table.documentId, table.uptoSeq).where(sql`${table.byAgentId} is null`),
  callUq: uniqueIndex("smart_versions_call_uq").on(table.documentId, table.callId),
  revisionIdx: index("smart_versions_revision_idx").on(table.revisionId),
  notBoth: check("smart_versions_not_both", sql`num_nonnulls(${table.byUserId}, ${table.byAgentId}) <= 1`),
  waitingIdx: index("smart_versions_waiting_idx").on(table.createdAt).where(sql`${table.revisionId} is null`),
}));

/**
 * Comments on words that no finished version has yet. Agents read finished versions, so a comment on something else would
 * make no sense to them. As soon as the words are in one, or turn out to be gone, the comment moves to Paperclip's own
 * comments on documents (`document_annotation_threads`) under the same ids, and its row here goes.
 */
export const smartComments = pgTable("smart_comments", {
  /** The comment's id, here and later. */
  id: uuid("id").primaryKey().defaultRandom(),
  documentId: uuid("document_id").notNull().references(() => smartDocuments.documentId, { onDelete: "cascade" }),
  /** The thread's id, here and later. The words carry it as their mark in the page. */
  threadId: uuid("thread_id").notNull(),
  /** The words, with what begins a thread; null in an answer. */
  quote: text("quote"),
  /** The page's last edit when the thread was begun: a version from there on has the words, or they are gone. */
  afterSeq: bigint("after_seq", { mode: "bigint" }),
  body: text("body").notNull(),
  authorUserId: text("author_user_id"),
  authorAgentId: uuid("author_agent_id"),
  createdByRunId: uuid("created_by_run_id"),
  /** Who has put a question mark on it. The agent hears of it once it can read the words. */
  askedByUserId: text("asked_by_user_id"),
  /** Who has resolved the thread meanwhile; on its beginning. */
  resolvedByUserId: text("resolved_by_user_id"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
}, (table) => ({
  documentIdx: index("smart_comments_document_idx").on(table.documentId, table.createdAt),
  /** One beginning for each thread, however often it is sent. */
  beginningUq: uniqueIndex("smart_comments_beginning_uq").on(table.threadId).where(sql`${table.quote} is not null`),
  oneAuthor: check("smart_comments_one_author", sql`num_nonnulls(${table.authorUserId}, ${table.authorAgentId}) = 1`),
}));
