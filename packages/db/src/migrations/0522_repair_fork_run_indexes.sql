-- paperclip:migration-compat online_compatible: repairs indexes on databases that ran the fork's earlier migration 0500, whose number this history gives to another migration; on every other database each statement finds nothing to do. Two indexes that no schema or migration of this release defines are dropped CONCURRENTLY. heartbeat_runs_company_native_issue_created_idx is rebuilt with the definition 0519 gives a new database, only where the stored definition differs: the old index is renamed (catalog-only, brief lock) and keeps serving reads until the new one is built CONCURRENTLY and valid, then it is dropped CONCURRENTLY. No column, constraint or row changes, so the previous release reads and writes heartbeat_runs unchanged; while it still runs, its lookups that used the two dropped indexes are answered without them, as on a new database. Every statement is idempotent because this file runs outside a transaction.
DROP INDEX CONCURRENTLY IF EXISTS "heartbeat_runs_company_issue_unbound_created_idx";--> statement-breakpoint
DROP INDEX CONCURRENTLY IF EXISTS "heartbeat_runs_company_ctx_issue_unbound_created_idx";--> statement-breakpoint
DO $$
BEGIN
  IF EXISTS (
    SELECT 1
    FROM pg_indexes
    WHERE "schemaname" = 'public'
      AND "tablename" = 'heartbeat_runs'
      AND "indexname" = 'heartbeat_runs_company_native_issue_created_idx'
      AND "indexdef" <> 'CREATE INDEX heartbeat_runs_company_native_issue_created_idx ON public.heartbeat_runs USING btree (company_id, native_issue_id, created_at DESC, id DESC) WHERE (native_issue_id IS NOT NULL)'
  ) THEN
    ALTER INDEX "public"."heartbeat_runs_company_native_issue_created_idx" RENAME TO "heartbeat_runs_company_native_issue_created_fork_idx";
  END IF;
END $$;--> statement-breakpoint
CREATE INDEX CONCURRENTLY IF NOT EXISTS "heartbeat_runs_company_native_issue_created_idx" ON "heartbeat_runs" USING btree ("company_id","native_issue_id","created_at" DESC NULLS FIRST,"id" DESC NULLS FIRST) WHERE "heartbeat_runs"."native_issue_id" IS NOT NULL;--> statement-breakpoint
DROP INDEX CONCURRENTLY IF EXISTS "heartbeat_runs_company_native_issue_created_fork_idx";