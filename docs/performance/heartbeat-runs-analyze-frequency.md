# Automatic ANALYZE of `heartbeat_runs`: how often it runs

At peak load the database's second-heaviest statement was the automatic `ANALYZE` of
`heartbeat_runs` (Performance Insights, 0.42 average active sessions, 0.34 of them CPU; the
fourth in the next hour read, 0.38 and 0.32). Each event allocation updates the run's row, and
PostgreSQL counts every changed tuple toward the table's next `ANALYZE`: it starts one after
`50 + 0.1 x live rows` changed tuples.

Migration `0597_heartbeat_runs_analyze_frequency` sets
`autovacuum_analyze_scale_factor = 1.0` on `heartbeat_runs`: the table is analyzed after one
table's worth of changed tuples, ten times less often. Automatic ANALYZE and autovacuum stay on
for the table; nothing else about them changes. The table lock the migration takes
(`SHARE UPDATE EXCLUSIVE`) blocks no read and no write.

## What an ANALYZE of this table costs, and why

Method: the migrated schema on PostgreSQL 18.1 (embedded), 60,000 `heartbeat_runs` rows with
values of production size (`result_json` 16 KB, `context_snapshot` about 29 KB, `runner_profile_json`
3 KB, `usage_json` 3 KB, a 40-range `log_span_index`, text excerpts of 0.6 to 3 KB; 3.3 GB of
TOAST), 61 indexes. `ANALYZE (VERBOSE)` reports buffers and CPU. One machine; the three whole-table
runs were within 2% of one another.

| What was analyzed | Time | Buffers (hits + reads) |
|---|---|---|
| the table as migrated, all 61 indexes | 11.5 s (user 8.6 s, system 2.9 s) | 6,278,000 |
| the same, naming one column (`ANALYZE heartbeat_runs (id)`), any column | 6.5 to 7.8 s | 4,350,000 |
| a copy of the table with no index, all columns | 0.47 s | 38,000 |
| that copy, 42 jsonb and text columns at `SET STATISTICS 0` | 0.19 s | 12,600 |

The columns are not the cost. Statistics on every column of the table, wide ones included, are
0.47 s of 11.5 s; setting every wide jsonb and text column to `SET STATISTICS 0` would save 0.28 s
(2.4%). PostgreSQL does not detoast a value wider than 1 KB for column statistics. What costs the
time is the indexes: `ANALYZE` evaluates each partial index's predicate on each of the 30,000 sampled rows
(41 of the 61 indexes are partial; their predicates read `result_json`, `context_snapshot`,
`runner_profile_json` and `usage_json`, and each evaluation detoasts and decompresses the value
again), and the expression of each expression index (22 indexes). The 8 expression indexes that are
not partial cost about 3 s of the 11.5; the planner uses their statistics, so they stay. The
predicates cost 7.5 s even when one column is named, and no statistics setting turns that off.

So the cure that does not change a plan is to run it less often.

## How often it runs

The same 60,000 updates of run rows (each sets `next_event_seq`, `updated_at` and
`native_source_cursors`, as the event allocator does), spread over 240 s, with autovacuum
at `autovacuum_naptime = 1s` and no cost delay, on the same table:

| Setting | Automatic ANALYZE runs | Time in them | Changed tuples not yet analyzed |
|---|---|---|---|
| default (0.1) | 6 | 77.8 s | 2,991 (next at 6,050) |
| `autovacuum_analyze_scale_factor = 1.0` | 0 | 0 s | 59,871 (next at 60,050) |

One ANALYZE per 6,050 changed tuples becomes one per 60,050. Autovacuum itself ran in both
(3 and 5 passes): only the ANALYZE was deferred.

## Plans

Statistics now age by up to one table of updates, not a tenth. The integration test
`heartbeat-runs-analyze-frequency.fork.integration.test.ts` compares the plans of ten statements
that read `heartbeat_runs` (the event allocator's UPDATE, four run lists, four ownership-inventory
reads, and the terminal-workspace sweep's active-run check) under freshly analyzed statistics and
under statistics from before every run row was updated once more and a fifth as many new runs
arrived (autovacuum's VACUUM, which refreshes the table's row and page counts, still runs): the
plans are identical.

What the test does not cover: plans depend on the share of live (`queued`, `running`) runs in the
table's statistics. With a seed in which 10% of the new runs were still running (the deployed
peak is 60 to 98 running runs), the sweep's check flipped from a nested loop
over `issues` to a hash join over a sequential scan of `issues` under older statistics. The share
moves with load in either setting; the change lets the statistics trail it for longer.

## Not done, and why

- `SET STATISTICS 0` on wide columns: 2.4% of one ANALYZE, and `IS NULL` tests on `log_span_index`,
  `legacy_process_settlement`, `log_excerpt_ref` and `next_action` read their null fraction.
- `SET STATISTICS 0` on the expression columns of non-partial indexes: it saves about 3 s of 11.5, but
  every statement that filters `context_snapshot->>'issueId'`, `taskId`, `taskKey` or the coalesced
  origin estimates its rows from those statistics.
- A smaller sample (a lower target on every column): it cuts the predicate cost in proportion,
  but changes the histograms and most-common-value lists of the columns every plan reads.
- Moving the counters and cursors that every event allocation updates to a narrow table would remove
  most of the table's changed tuples; that is a different change.

## Measuring it on the deployed database

The digest of the automatic ANALYZE of `heartbeat_runs` in Performance Insights, CPU average active
sessions, in an hour of the same load before and after the build serves; or `autoanalyze_count` and
`total_autoanalyze_time` of `pg_stat_user_tables` for the table over the same hours. Revert if the plan
of any statement that reads the table worsens, or if the ANALYZE's CPU does not fall.
