# Run log and provider trace object storage

Instances configured for S3-compatible file storage automatically use the
`s3_segments` backend for new run logs and opted-in provider traces. Postgres
retains the existing run/trace references and lifecycle rows.
It adds no payload table, per-record SQL, or database-to-object compactor.
Structured `heartbeat_run_events` retain their existing database path. Native
events already committed there before a Runner ACK also provide the recovery
source for an interrupted canonical native log export. No additional event copy
or payload write is introduced.
When native object logging uses runtime observability credentials, their log
redaction values are registered once in the existing encrypted run-secret
registry. This is bounded redaction metadata, not a transcript copy or a
per-event write. Agent identity private material stays in its existing key store.

## Configuration

No additional storage configuration is required. The existing instance
`storage.provider` setting, or `PAPERCLIP_STORAGE_PROVIDER`, selects storage.
The same config-file S3 fields and `PAPERCLIP_STORAGE_S3_*` overrides select the
bucket, endpoint, region, prefix, and path style used by product files. Credentials
use the same AWS SDK chain. Local-disk instances keep `local_file` logs and traces.

`PAPERCLIP_RUN_LOG_PIECES=true` opts in to writing new run logs as numbered
pieces, one object for each batch. It is off by default. Configure and mark the
[run log stores](#run-logs-as-numbered-pieces) before turning it on.

The instance's existing S3 prefix is preserved. The folders underneath it are:

```text
<existing-prefix>/run-logs/segments-v1/<company>/<agent>/<run>/
<existing-prefix>/run-logs/logs-v2/store.json                     operator's mark
<existing-prefix>/run-logs/pieces-v2/<company>/<run>/n-0000000001  numbered pieces only
<existing-prefix>/provider-traces/segments-v1/<company>/<run>/<trace>/<channel>/
<existing-prefix>/<company>/...    existing product files
```

Cloud's existing provisioning supplies a separate bucket and bucket-scoped
credentials for each stack, plus the stack's encryption key. The app reuses that
boundary rather than selecting a global customer bucket. Within a stack, journal
keys remain company/run scoped. Cleanup lists only the resource's own prefix;
it cannot sweep other companies, other stacks' prefixes, or product files.
Folders are organization, not a substitute for bucket permissions or API access
checks. Shared-bucket self-hosted deployments must retain their existing distinct
instance prefixes and appropriate storage credentials.

Legacy run rows retain their recorded backend until verified migration. Their
pre-existing `RUN_LOG_S3_*` mirror settings and key paths remain supported for
legacy reads and writes. They do not override instance storage for new journals.
Use stable bucket/prefix settings across replacements and releases.
As with existing product files, changing the instance bucket or prefix is a
separate storage move and requires copying the complete namespace and preserving
its keys before changing configuration. Switching to local storage does not move
existing S3 evidence. Readers reject an unavailable external store; they never
substitute an empty local log. Restore the original stack's storage profile to
read its history. This upgrade migrates legacy local evidence into the existing
stack store; it does not introduce bucket relocation or reverse migration.

Raw capture still requires its existing explicit capture request. Its encryption
uses the existing vault key, from `PAPERCLIP_SECRETS_MASTER_KEY` or the existing
configured key file. Cloud already supplies the environment key. No separate
trace key is introduced, and a missing vault key fails rather than creating a
replacement. Disposable deployments must preserve the existing vault key along
with their other secrets.
Raw payload and index objects
use AES-GCM with a key derived for the particular company/run/trace/channel.
The bounded head holds only ownership, range, digest, and publication metadata.
Existing capture opt-in, redaction, instance-admin access, task/company access,
reveal/download auditing, and the 24-hour capture expiry remain in effect.

The provider must enforce `If-None-Match: *` and ETag `If-Match`, return ETags,
and support prefix-scoped paginated listing. Claiming the first journal performs
a conditional-write capability probe. A backend which ignores preconditions is
rejected. Before deploying this release to an S3-configured production instance,
qualify the provider's conditional writes, range/read consistency, encryption,
object versions, and cleanup. AWS API compatibility alone is insufficient evidence.

## Publication and operating limits

Each batch uploads immutable payload segments and merges equal-height index
roots into immutable binary nodes, then conditionally publishes one head object.
The head carries at most 53 ordered roots. Every normally published payload and
index node remains reachable; appends do not leave superseded index copies.
Interrupted or fenced uploads can leave unpublished objects, which remain inside
the resource prefix for scoped deletion. The head is the commit
boundary. A stale writer can upload an orphan but cannot replace the current
owner's published history. An uncertain response is reconciled against the exact
head before returning a durability receipt. Committed reads use immutable roots,
so publication cannot change the bytes behind an already selected snapshot.

An individual store `append` resolves only after publication. Heartbeat's
`onLog` diagnostic callback waits for bounded admission without serially
waiting for each network batch. At capacity it waits for space; admission beyond
the bounded waiting allowance is rejected without poisoning accepted batches.
Transient network, 409, 429 and server errors receive bounded retries. A 412
or a changed head fences the stale writer; a 409 alone does not prove ownership
loss or conditional-write support. A claim can lose the head race to the writer
it supersedes, for example a server that flushes and closes its log while it
shuts down. That head keeps its generation and owner, so the claim claims again
from it and keeps its bytes, within the same 60-second claim deadline. A head
from another claim, or a deletion, still fails the claim. Live log messages and
progress are published after storage confirmation. Finalization rejects new
enqueue calls and drains already-started bounded admissions, including calls
waiting for capacity, before closing and hashing the stream. Logging failure
reports incomplete persistence and leaves the final size/digest unknown rather
than claiming a complete snapshot. The original progress projection remains
coarsely throttled; concurrent batch completions share a single progress write.

Defaults and fixed safeguards:

| Limit | Value |
| --- | --- |
| Dirty batch deadline | 1 second, configurable from 1 ms to 30 seconds |
| Segment target | 1 MiB |
| Pending bytes per writer | 8 MiB |
| Pending run-log bytes per process | 64 MiB |
| Additional waiting admission | 8 MiB / 32 calls per process |
| Concurrent run-log flushes | 4 |
| Concurrent journal object operations | 8, with 32 queued operations |
| Object operation/batch cancellation deadline | 15 seconds |
| Current index fanout / maximum roots | 2 children / 53 roots |
| Journal head read bound | 64 KiB |
| Trace encoded payload bound per sidecar | 192 MiB, in addition to the existing raw capture limit |

A configured but empty log store sends no periodic request. Dirty buffers,
capture file-change events, and actual retention/retry obligations drive work.
Use request/transfer counts, byte volume, steady versus bursty producers,
concurrent runs, and control/API latency to size a deployment. The local S3
qualification is a synthetic workload, not a production cost forecast.

Finalization streams the committed bytes once to compute the existing complete
file SHA-256. It does not re-upload the entire log. Range indexes avoid loading
all segment descriptors to read a tail. Historical consumers, UTF-8/NDJSON record
alignment, issue previews, feedback, and customer-success inspection dispatch
through the persisted backend. Logical reads retain the existing authorization.
On-demand native repair closes its verified committed range with an exact byte
count and leaves an unavailable full-file SHA-256 null. It does not make a log
page request re-download the entire archive to compute that optional digest.

## Run logs as numbered pieces

A log in this form has `log_store` = `s3_logs_v2:<name>`. The form is described in
`server/src/services/run-log-pieces.ts`. Batching, limits, reads
and repair from event rows use the same code as `s3_segments`. The two forms
share the process limits above: 64 MiB pending and up to 8 MiB or 32 calls
waiting for admission. Neither gets a second allowance.

| | `s3_segments` | Numbered pieces |
| --- | --- | --- |
| Writes for each batch | about 3: segment, index node, head | 1 |
| Writes to open and close a log | 2 | 2 |
| What keeps a second writer out | ETag `If-Match` on the head | `If-None-Match: *` on the next number |
| Overwritten objects | the head, with every batch | none |

- **The setting decides only for logs that are opened from then on.** A log keeps
  the form it was opened in, also when another server takes it over or adds to it,
  whatever the setting says there. No existing log is converted.
- **Do not enable this setting while any server that does not understand this
  form is running or could return**, including a rollback. An older deletion
  job can clear rows before it encounters an unknown form.
- **One store holds the entire log.** `PAPERCLIP_RUN_LOG_STORES` is a JSON
  array of entries with `name`, `address`, `region`, `bucket` and `digits`.
  Names are unique and match `^[a-z0-9][a-z0-9-]{0,30}$`. Assign each of
  `0123456789abcdef` exactly once. The first digit of the run ID selects
  the entry. Use the URL origin as the address. Without the table, `main`
  has all digits and the existing region, bucket and endpoint, or
  `https://s3.<region>.amazonaws.com` if no endpoint is set. The prefix,
  credentials and path style are unchanged. Other logs do not move.
- **Before use**, put this mark in each store at `run-logs/logs-v2/store.json`
  below the configured prefix, substituting the exact values for that store:
  `{"form":"paperclip.run-log-store.v1","name":"main","address":"https://s3.us-east-1.amazonaws.com","bucket":"example","digits":"0123456789abcdef"}`.
  The server checks the mark before even testing conditional writes. It caches
  success only. A bad table, a different recorded name or a missing or mismatched
  mark stops the operation. Do not move a digit of an existing log to another store.
  Servers need list, read and conditional write access.
- **No server deletes a log in this form.** The objects may lie under a bucket rule
  that refuses every delete. The one test object, `conditional-probe-v2`, lies outside
  both folders and stays. A content deletion that meets a run with such a log
  stops before clearing its first row. The job stays open and names the run.
- **A takeover lists every page** before it claims a number. A gap fails with
  `run_log_piece_missing`. It never fills the gap with a claim. If storage is
  unavailable for the list, the start waits as it does for other storage requests.
- **A reader can show a prefix.** The greater of the last output progress
  and the recorded size is a lower bound. Even a matching close can have
  later pieces. Only a `final` at or beyond the bound ends discovery without
  a probe. A concurrent write may still arrive after the snapshot.
- **A missing number can temporarily look like the end of an open log.** When the
  next piece is absent, readers check the list at most once per minute per log
  and process, including initial discovery. The first such read after the minute
  checks again and reports a gap. Only the count or a proven gap is kept for the
  minute. If the list call itself fails, the readers waiting for it get that
  error and the next read asks the store again. No background job runs. Cached immutable pieces
  can still serve their original bytes. If the store loses an entire suffix and
  there is no recorded size or remembered later number, the list cannot prove
  the loss. It may stay invisible until comparison with the event rows.
- **A whole read checks the chain from number one through the snapshot's last
  piece**, including claims, closes and empty logs. A range starting at zero
  starts with piece one. Otherwise it starts with the piece containing the byte
  immediately before the range. It checks every link inside that interval through
  the last requested byte, including trailing claims and closes if the range
  reaches the end. This covers links across successive pages. It checks each
  fetched piece's own length and checksum, but not links across index jumps or
  outside that interval. A bad link reports `run_log_piece_chain_broken`.
- **Each write carries its SHA-256** (`x-amz-checksum-sha256`), and the store refuses
  other bytes.

To recover the bytes without the database, list `pieces-v2/<company>/<run>/`
under `run-logs` in the selected store. Piece 1 is a claim with the owner.
The first line is JSON. Its last field, `headSha256`, covers the exact bytes
up to the first hex digit, including the opening quote and any unknown fields.
Check `previous` against the whole preceding object. Check `sha256` against the
bytes after the newline. Join those bytes in number order.

A fresh writer checks the lease and lists every page. It verifies the last
piece and link, checks the byte floor and checks for a final marker. It
rechecks ownership before claiming. Each claim has a fresh writer ID.
Only identical bytes at a taken name count as a successful retransmission.
The start binds its store and clears the seal once under the controller and
run locks. It sends no lines if that fails, or if it cannot ask for its
ownership again under those locks. A failed batch stops the writer;
the run can end with the log open. Storage outages can delay a start for
five minutes and a repair for two. Ordinary writes have a short deadline.

A close permits late events. A read at the end of a native log can reopen
a stale seal. A repair checks the source prefix, adds missing events, closes
and records the size and digest together. If the previous writer did not
close, lines without event rows can be lost. The claim and later pieces carry
`mayHaveLostLines: true`. The log response includes it, and a
`run_log.possible_loss` event records it once per run.

A later release can write a `final` piece with `logSha256` over all log bytes,
or `logs-v2/<company>/<run>.closed.json`. This release writes neither. Either
prevents further claims, even with late events. Repair can restore a missing
or smaller seal without writing a piece. Keep all the objects.

## Durability boundary

Committed log receipts and captured object prefixes survive web disk loss.
Output still buffered only by the current web process has no durable receipt.
The live log path waits for publication before showing that output. Raw sidecar
capture remains optional; a crash can leave an incomplete uncommitted tail, and
only durably closed channels plus valid terminal markers qualify as complete.

Native PRP events have a surviving source: the control port already commits
validated, redacted events before acknowledging them. The S3 head checkpoints
the highest exported database event cursor with the batch's bytes. A replacement
replays later native source rows in bounded 16-row pages, checks their identity
and canonical hash, and exports the same `paperclip.prp.event` representation
through normal log redaction/compaction. Late callbacks and duplicate delivery
cannot append the same source record again. This is a canonical native export;
generic stdout, stderr, and raw provider traces are not reconstructed from event
rows. The control ACK and sparse checkpoint formats remain unchanged.

A start in any form asks again whether the run is still its own, in the transaction
that names the log in the run's row. If the row refuses, the start leaves the log open
and writes no line. If a local or segment log cannot be named because the write fails,
the failed run ends its log as usual.

The end of a native run compares the log's last event with the run's newest exportable
row before it closes the log, and writes missing events first. This final comparison
and replay have a 30-second timeout. The run can wait longer, for earlier recovery or
for writes that the log has already accepted. If the comparison or replay fails or
times out, the log stays open, and the run tries once to save a
`native_log_short_at_run_end` lifecycle event. Otherwise the run closes the log in
three steps, and each can fail. The first step finishes any pending batch. It can
fail, for example, while saving the last log bytes, writing an index node or
publishing the new end in the head. If this step fails, the log stays open. An attempt
tries once, at the first log failure it reports, to save an
`object_log_persistence_failed` event. The second step marks the log as closed. If the
store refuses that write, the log stays open. If neither its reply nor a check of the
head confirms it, the log may already be closed. The third step reads the log back for
its digest. If only that fails, the log is closed. A failure in the second or third
step adds no event to the run. A failure in any of the three gives a process warning.
After every failure described here, the end of the run records no size and no digest.
Two cases differ. A log on the local disk cannot be left open, so it is closed with
its size, also after a start that was refused. A run in legacy mode closes its log
when its row could not be written. A native run's log stays open there.
The next eligible read tries to complete the log from the rows. If it succeeds, it
records the size, but no digest.

An event can still commit while the log closes, or after it. An earlier release could
also close a log that lacked everything since a controller change. So a read that
reaches the end of a closed native log compares the source cursor in the log's head
with the run's newest exportable row. For segment logs, only a closed head at the recorded size with
an earlier cursor can reopen the log. A missing or mismatched head leaves the size
and digest intact. The transaction that clears them records the old seal and the
comparison in a lifecycle event. Recovery adds missing events at the end and
records the new size without a digest. An older head can lack a cursor even when
the log is whole. If verification adds no bytes, recovery restores the old digest.
The restored seal and reopening event together cover that source row across
restarts. A newer source row still triggers comparison on the next end read.
No stored byte or existing event row changes.
Before any event rows are removed, every log must have been compared with its rows.

Closed-log comparison is on by default. To stop it without a new build, set
`PAPERCLIP_REPAIR_CLOSED_RUN_LOGS=false` on each API process and restart it.
This does not disable open-log recovery, live export retries or the comparison at
run end.

A read waits at most eight seconds for its log to be completed, because a run page
gives up after 15. The work goes on for up to two minutes, also when the reader has
left, and the next read has its result. A browser that already holds the end of an
ended run's log asks again only after a reload. After a failed write, readers serve
the published prefix for 30 seconds. The pause doubles on further failures up to
600 seconds. Unproven coverage, corrupt source rows and timeouts pause repair for
600 seconds; a writer conflict pauses it for 60. The pause travels with the open
log across processes. A successful close never delays comparison of a late event,
even when the log contained only diagnostics. An `interrupted` run is not completed.

To repair a known short log, read its last page through
`GET /api/heartbeat-runs/{id}/log`, and read it again after two minutes if it is large.

While a run goes on, an export that failed to start is tried again at a later event.
The wait is one second and doubles, for at most six tries, because each try can read
the whole saved log.

A saved record is proved by comparing the complete record with its redacted source
row. It need not pass the event schema itself, because a redaction mark can be
longer than the value it replaces.

Recovery runs before native execution reconnects. If the run settled before its
archive finished, the normal log API, issue preview, or feedback reader can repair
it after the native controller lease expires. Concurrent requests share recovery;
final metadata is saved only when no later native source remains. Read-only
customer-success inspection reads the currently published prefix. A failed
repair leaves final size/digest unknown and preserves the existing source.
Retained native events are not deleted by Runner cleanup. Recovery adds bounded
reads and one final metadata update, with no new per-record SQL on the normal
contiguous output path. Raw optional capture can still be incomplete after a crash.
Credential-update, retained-cleanup, and trace-reprojection records have separate
source namespaces and do not enter this log export. Corrupt canonical records
fail integrity validation. A repair started by feedback or a comment lookup has a
30-second lifetime. Cancellation aborts that work only if no readers remain. A log
page keeps the repair alive even after its reader leaves. Published cursors survive
so a later request can resume.
Live export and recovery both redact the existing agent identity and known run
secrets before publication. Recovery reads existing identity material without
provisioning a key. If best-effort repair loses ownership or fails, ordinary log
reads serve the published prefix and leave completion metadata unknown; request
cancellation still propagates.

The [remote continuity](testing-native-remote-continuity.md) protocol and the
parent deployment's other filesystem and HTTP handoff requirements still apply.

## Trace deletion, expiry, and sleep

Deletion/expiry denies reads through a database tombstone before payload cleanup.
Object journal tombstones prevent further publication. If an active writer may
have an in-flight upload, cleanup waits at least 30 seconds and remains a durable
retry obligation. A successful manual DELETE requires payload cleanup; an
unsettled cleanup returns a retryable failure, and the shared retention worker
retries it. Tombstones remain after object removal. Historical backups and
object-version retention need a separate operator policy; an ordinary DELETE
must not be mistaken for erasure of historical versions.

The shared coordinator restores expiry/cleanup work on startup and registers
actual deadlines for local and external captures. New local inserts also wake it;
expired backlogs drain in bounded pages. No completed-history polling is added. Trace expiry
is not yet part of Cloud's durable wake contract, so outstanding trace deadlines
conservatively block instance sleep. Removing that blocker requires qualification
of the corresponding external wake, not a longer polling interval.

Trace expiry and failed-deletion recovery remain registered when
`HEARTBEAT_SCHEDULER_ENABLED=false`. Disabling agent scheduling does not disable
retained-data cleanup. The worker still respects warm standby, admission drain,
actual deadlines, and shutdown.

## History migration and rollback

S3-configured servers automatically migrate retained local history in the background.
No command or extra configuration is required. The existing delivery coordinator
starts the upgrade outside request handling, independently of the heartbeat
scheduler toggle. Each batch processes at most one log and one trace, then yields
for one second. Existing references are the durable work inventory. Restarting
reconstructs unfinished work from those references; already migrated rows are
excluded. No new payload or job table is added.

The bounded online durable-data preparation pass also drives log and trace
pages before its final eligibility check. It shares the background worker's page
owner and settled-native archive rules. A busy owner is deferred rather than
starting a competing transfer. Page cursors survive a spent preparation budget.
The pass reports its current migration results, not a previous background sweep.
Active writers and unproven sources remain blockers. An aborted transfer keeps
its ownership and tracked work until the transfer actually settles.

Active writers, missing files, corrupt data, and storage failures leave history
unresolved. Other pages continue. The server logs each blocked resource and a
pass summary. Unresolved passes retry after five minutes, with backoff up to
30 minutes. Transport failures retry through the shared coordinator. After all
retained history is migrated, the worker stops querying and contacting storage.
Trace source hashing and remote verification stream bounded chunks instead of
loading a complete capture into server memory. The worker cancellation signal
reaches file reads, trace opening, conditional probing, uploads and verification.
Local-disk instances do not register this worker. Outstanding migration conservatively
blocks instance sleep, and shutdown aborts the batch and waits for owned work.

Deploy compatible readers and stop old binaries from starting new local runs.
The upgrade waits for existing writers to settle and their leases to expire.
Keep the source volume attached until migration completes and clean-filesystem
reads pass. Automatic copying cannot recover a file after its only copy is lost.

`server/scripts/migrate-run-evidence.ts` remains an optional diagnostic and repair
tool. Its default is a read-only inventory; `--apply` runs the same verified
importer used by the automatic worker. `--company`, `--after-run`, `--after-trace`
and `--limit` allow scoped investigation against an explicitly selected
`DATABASE_URL`. Normal upgrades do not require this tool. It does not stop agents,
select a production target, delete source files, or certify volume removal.

For logs, migration verifies exact local bytes or a mirror with proven length
and digest, compares any previously uploaded prefix, verifies remote SHA-256,
then conditionally changes the run's backend/reference. Unknown-completeness
mirrors, missing/corrupt payloads, and active writers block publication. Existing
trace bytes, download ordering, integrity state and original expiry are retained.
Neither path fabricates missing historical data or extends trace retention.
For finalized native logs, matching the recorded size and SHA-256 proves the
complete legacy file, including display chunks truncated by the existing 64 KiB
formatter. Migration preserves those exact bytes and records the settled source
cursor. If either completeness field is absent, a bounded NDJSON scan must prove
ordered coverage of the existing canonical source records. Missing ranges or
chunks whose identities cannot be verified block publication as
`native_log_source_coverage_unproven`. A database's latest event cursor alone
does not establish completeness. Publication checks that the original reference,
completeness metadata, and source cursor have not changed. Keep the original
volume and resolve blocked inventory before cutover.

The offline ephemeral-enrollment process can also preserve unfinalized native
local files as read-only `s3_archive` logs. This path requires
`PAPERCLIP_EPHEMERAL_MIGRATION=true`, all old deployments stopped, no queued or
running execution anywhere in the instance, and expired writer/finalizer leases.
The global execution check runs at page boundaries; per-run ownership and
metadata checks still fence every publication. New execution fails the page and
enrollment, while verified copies remain available for a safe retry.
It copies exact surviving bytes to a separate `<run>.archive` journal, checks
that the local source did not change, and verifies the remote SHA-256 before
switching the run's reference. It supports terminal `interrupted` runs as well.
It does not treat an unproven mirror as an original file or ignore a recorded
size/digest mismatch.

For online preservation of settled native files, use
`server/scripts/migrate-run-evidence.ts --preserve-settled-native-files` with
the existing company, cursor, limit and apply options. This separate mode does
not require global idle. It requires a native run with a finished status and
an explicitly released finalizer in `committed` or `terminal_failure`, no pending
attempt, no physical finalization owner, no retained allocation for that run,
and no task execution or checkout bound to it. A stale controller deadline or
historical PID does not establish this authority. Unknown recovery states stay
blocked; a terminal failure's existing blocked warning remains unchanged.

The online path locks the native finalization scope and rechecks the source
row, owner generation and reference before publication. The source must use its
canonical company/agent/run filename, with no aliases, symlinks or hard links.
It streams and verifies the exact local bytes, then publishes the read-only
archive and an activity receipt in one guarded transaction. Originals remain
on disk. A changed source or owner leaves the original reference unchanged.
This mode keeps raw history separate from canonical native-event coverage,
including when the original source has an integrity warning.

An archive preserves historical evidence; it does not certify a complete native
transcript. The run's status, canonical events, and original completion metadata
remain unchanged. Archive readers do not append missing native events, and
writers cannot reopen or modify the archive. Its source cursor remains zero.
The canonical importer retains its strict native coverage checks. Both the
background worker and online preparation may delegate a settled native source
with unproven coverage to the guarded read-only archive path.
Rollbacks after enrollment require readers that support `s3_archive`.

A finalized local log can grow after its size and SHA-256 were recorded, for
example when a later attempt of the same run appended to the file. When the
recorded size and SHA-256 match a prefix of the current file, both the online
and offline paths archive every current byte as a read-only `s3_archive` log,
update the run's size and SHA-256 to the archived bytes, and record the original
prefix proof and the archived proof in a `run.historical_log_archived` activity
entry in the same transaction. When the recorded proof matches no prefix of the
file, the log stays on the volume and is reported as
`legacy_recorded_log_not_a_prefix`. The longer bytes must come from the local file;
a longer mirror copy stays blocked as `mirror_completeness_unproven`. While the
run still has a pending or leased attempt, the log stays blocked as
`legacy_writer_retry_pending`, and the publication rechecks this condition.

An interrupted trace import keeps an `s3-import-v1:` reference: reads still use
the original local sidecars, while deletion and expiry retain responsibility for
the staged object prefix. The automatic worker resumes the verified switch after restart or retry.
Ordinary local traces have no S3 cleanup dependency.

Keep the volume until every retained item has been verified from a clean web
filesystem. Rollback must use a compatible reader against the same remote state.
An older binary or stale local volume is not a valid rollback target after new
external writes. Enforce that floor in the owning deployment procedure.

## Qualification

Run the storage, recorder, migration, privacy and retention tests. The opt-in
S3/Postgres integration fixtures use `PAPERCLIP_LOG_TEST_S3_ENDPOINT` and a dedicated
`PAPERCLIP_RUN_EVIDENCE_MIGRATION_DATABASE_URL` ending in `_test`. They create
unique test buckets and schemas, and remove only those resources. The privacy
route suite also accepts `PAPERCLIP_RUN_LOG_PRIVACY_TEST_DATABASE_URL` for a
dedicated, fully migrated database ending in `_test`; it clears its fixtures.

`server/scripts/qualify-object-run-logs.ts` exercises the actual AWS SDK against
a loopback test backend, confirms exact replacement reads and stale-writer
rejection, and reports requests/bytes/timing. It uses synthetic credentials and
refuses a non-loopback target. This proves its tested transport and workload;
production-provider qualification and actual Railway deployment remain separate.

`server/scripts/qualify-native-log-recovery.ts` uses the real Rust
`recovery-fixture` example, real Postgres, the control port, production recorder,
and S3 backend. It kills the controller after Runner ACKs but before the S3
cursor catches up, deletes that controller's directory, and restores sparse
control state into a fresh controller. It checks exact source order, no duplicate
records, the same surviving Runner PID, and control/Stop responsiveness. Build
the example with `cargo build --locked --manifest-path packages/paperclip-runner/runner/Cargo.toml -p paperclip-runner-core --example recovery-fixture`.
It accepts the same two explicit loopback test endpoints and creates a private
schema and bucket. This deterministic protocol experiment does not qualify a
live provider, remote execution environment, or production S3 vendor.
