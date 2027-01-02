import { integer, jsonb, pgTable, text, timestamp } from "drizzle-orm/pg-core";

/**
 * Fork: the secrets master keys whose encrypted values this instance still holds. It never holds a master key.
 * Instance-wide, because one master key serves every company of the instance.
 */
export const secretsMasterKeys = pgTable("secrets_master_keys", {
  /** The key's short name: the first 12 hex characters of its SHA-256. */
  keyId: text("key_id").primaryKey(),
  /** Since when servers encrypt with this key. The newest one is the current key. */
  writingSince: timestamp("writing_since", { withTimezone: true }).notNull().defaultNow(),
  /** Set once nothing is encrypted with it any more. From then on a server may start without it. */
  retiredAt: timestamp("retired_at", { withTimezone: true }),
  /** For a retired key: what its derived secrets come from, encrypted with the current key. Old run traces need it. */
  derivationRoot: jsonb("derivation_root").$type<Record<string, unknown>>(),
  /** How far the program that encrypts older values again with this key has come. */
  progress: jsonb("progress").$type<Record<string, unknown>>(),
  /** When that program last replaced a value. A server that started before can still hold the older one in memory. */
  lastReplacedAt: timestamp("last_replaced_at", { withTimezone: true }),
});

/** Fork: which key each server process encrypts with. One row for each start; a running server keeps `seenAt` fresh. */
export const secretsMasterKeyServers = pgTable("secrets_master_key_servers", {
  bootId: text("boot_id").primaryKey(),
  keyId: text("key_id").notNull(),
  startedAt: timestamp("started_at", { withTimezone: true }).notNull().defaultNow(),
  seenAt: timestamp("seen_at", { withTimezone: true }).notNull().defaultNow(),
  stoppedAt: timestamp("stopped_at", { withTimezone: true }),
  /** Latest read-only sign-in recovery directory survey. Null means no usable report, never "no files". */
  recoveryDisk: text("recovery_disk"),
  filesCheckedAt: timestamp("files_checked_at", { withTimezone: true }),
  olderFiles: integer("older_files"),
  unreadableFiles: integer("unreadable_files"),
});
