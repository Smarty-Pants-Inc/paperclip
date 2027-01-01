-- paperclip:migration-compat online_compatible: The previous release names its columns on every insert and never reads this one, so the default only adds a value to its rows. The column is nullable and gets its default in a statement of its own, so no row is rewritten and each table lock is brief.
ALTER TABLE "runner_api_response_reservations" ADD COLUMN IF NOT EXISTS "inserted_xact" bigint;--> statement-breakpoint
ALTER TABLE "runner_api_response_reservations" ALTER COLUMN "inserted_xact" SET DEFAULT (pg_current_xact_id()::text)::bigint;--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "runner_api_response_reservations_company_xact_idx" ON "runner_api_response_reservations" USING btree ("company_id","inserted_xact") WHERE "runner_api_response_reservations"."inserted_xact" is not null;--> statement-breakpoint
ANALYZE "runner_api_response_reservations";
