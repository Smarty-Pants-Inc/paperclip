import { sql } from "drizzle-orm";
import { check, pgTable, primaryKey, text, timestamp, uuid } from "drizzle-orm/pg-core";
import { heartbeatRuns } from "./heartbeat_runs.js";

// The original controller admission, not the remapped public item event.
export const nativeToolOutputAdmissions = pgTable("native_tool_output_admissions", {
  companyId: uuid("company_id").notNull(),
  runId: uuid("run_id").notNull().references(() => heartbeatRuns.id),
  normalizedSessionId: uuid("normalized_session_id").notNull(),
  runnerInstanceId: text("runner_instance_id").notNull(),
  sourceEventId: text("source_event_id").notNull(),
  callId: text("call_id").notNull(),
  operationId: text("operation_id").notNull(),
  turnId: text("turn_id").notNull(),
  itemId: text("item_id").notNull(),
  inputDigest: text("input_digest").notNull(),
  inputEventSha256: text("input_event_sha256").notNull(),
  committedAt: timestamp("committed_at", { withTimezone: true }).notNull().defaultNow(),
}, table => ({
  pk: primaryKey({ name: "native_tool_output_admissions_pk", columns: [table.companyId, table.runId, table.sourceEventId] }),
  digests: check("native_tool_output_admissions_digests", sql`${table.inputDigest} ~ '^[0-9a-f]{64}$' and ${table.inputEventSha256} ~ '^[0-9a-f]{64}$'`),
}));
