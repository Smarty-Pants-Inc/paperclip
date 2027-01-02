import { sql } from "drizzle-orm";
import { check, jsonb, pgTable, uuid } from "drizzle-orm/pg-core";
import { heartbeatRuns } from "./heartbeat_runs.js";

/**
 * Ours. A copy of the two secret registries of a run's saved context (paperclipSecretRedactions and
 * paperclipOutputSecretRedactions), so that masking a task's text does not open the saved contexts of all its runs, which
 * hold megabytes each. The context stays the record. A database trigger on heartbeat_runs writes the copy in the
 * transaction of every write of a context, whoever writes it, so no code here writes it for a run that changes.
 *
 * - `registries` holds each of the two keys that the context has, exactly as stored there, malformed or not. `{}` says that
 *   the context has neither.
 * - A run WITHOUT a row was saved before this table was there and has not come over yet (keepIssueRunRegistries,
 *   run-secret-redaction.ts). That never means "no secrets": its registries are read from its context.
 * - A row goes with its run. Its company is the run's; it has no foreign key of its own, because checking one would lock
 *   the company's row from inside a write of a run, and the deletion of a company takes these two locks the other way round.
 */
export const heartbeatRunSecretRegistries = pgTable("heartbeat_run_secret_registries", {
  runId: uuid("run_id").primaryKey().references(() => heartbeatRuns.id, { onDelete: "cascade" }),
  companyId: uuid("company_id").notNull(),
  registries: jsonb("registries").$type<Record<string, unknown>>().notNull(),
}, t => [
  check("heartbeat_run_secret_registries_object_check", sql`jsonb_typeof(${t.registries}) = 'object'`),
]);
