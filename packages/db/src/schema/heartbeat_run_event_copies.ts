import { bigint, index, jsonb, pgTable, text, timestamp, uuid } from "drizzle-orm/pg-core";

/** One durable note per run. No FK: even a run that disappears must not take the file's address with it.
 * Only verified notes matching the current run and store count. The last address alone proves nothing. */
export const heartbeatRunEventCopies = pgTable(
  "heartbeat_run_event_copies",
  {
    runId: uuid("run_id").primaryKey(),
    companyId: uuid("company_id").notNull(),
    kind: text("kind").notNull().default("event_copy"),
    state: text("state").$type<"waiting" | "copying" | "verified" | "mismatch">().notNull(),
    reason: text("reason"),
    storeId: text("store_id").notNull(),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull(),
    runFinishedAt: timestamp("run_finished_at", { withTimezone: true }).notNull(),
    nextEventSeq: bigint("next_event_seq", { mode: "number" }),
    objectKey: text("object_key"),
    objectVersion: text("object_version"),
    byteSize: bigint("byte_size", { mode: "number" }),
    contentBytes: bigint("content_bytes", { mode: "number" }),
    wrappedKey: jsonb("wrapped_key").$type<Record<string, unknown>>(),
    contentSha256: text("content_sha256"),
    eventCount: bigint("event_count", { mode: "number" }),
    verifiedAt: timestamp("verified_at", { withTimezone: true }),
  },
  (table) => [index("heartbeat_run_event_copies_started_idx").on(table.startedAt, table.runId),
    index("heartbeat_run_event_copies_company_idx").on(table.companyId)],
);

// A check may be reset or even lost. Never infer that a run is whole from
// the absence of its copy note. Pin the original and the remaining rows.
export const heartbeatRunEventShortenings = pgTable(
  "heartbeat_run_event_shortenings",
  {
    runId: uuid("run_id").primaryKey(),
    companyId: uuid("company_id").notNull(),
    storeId: text("store_id").notNull(),
    objectKey: text("object_key").notNull(),
    wrappedKey: jsonb("wrapped_key").$type<Record<string, unknown>>().notNull(),
    contentSha256: text("content_sha256").notNull(),
    keptSha256: text("kept_sha256").notNull(),
    nextEventSeq: bigint("next_event_seq", { mode: "number" }).notNull(),
    runFinishedAt: timestamp("run_finished_at", { withTimezone: true }).notNull(),
    shortenedAt: timestamp("shortened_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (table) => [index("heartbeat_run_event_shortenings_company_idx").on(table.companyId)],
);
