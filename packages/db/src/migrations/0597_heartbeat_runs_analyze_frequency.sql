-- paperclip:migration-compat online_compatible: one catalog-only storage-parameter change on heartbeat_runs (autovacuum_analyze_scale_factor). It rewrites no rows, builds no index and changes no column or constraint the previous release reads or writes; the table lock it takes (SHARE UPDATE EXCLUSIVE) blocks only VACUUM, ANALYZE and other DDL on the table, never a read or write. lock_timeout bounds the wait behind a running ANALYZE; autovacuum cancels itself when a statement waits on its lock. The statement is idempotent on replay.
SET LOCAL lock_timeout = '15s';--> statement-breakpoint
-- Automatic ANALYZE on heartbeat_runs ran back to back: every event allocation updates the run row, and PostgreSQL
-- starts an ANALYZE after 50 + 0.1 x live rows changed tuples, counting every update. Each ANALYZE samples 30,000 rows
-- and evaluates the 41 partial-index predicates and 22 index expressions over each sampled row's large jsonb values,
-- which is almost all of its cost. Analyzing after one table's worth of changed tuples instead (10 times less often)
-- keeps ANALYZE on and keeps the table's statistics: they describe company, agent, status and time spread, which
-- ordinary updates of existing rows do not move.
ALTER TABLE "heartbeat_runs" SET (autovacuum_analyze_scale_factor = 1.0);
