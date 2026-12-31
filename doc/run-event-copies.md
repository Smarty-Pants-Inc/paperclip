# Copies of finished runs' event rows

The server never schedules copying. The manual `copy` command neither
changes the event table nor deletes files. A note in
`heartbeat_run_event_copies` records one run's last attempt. A file alone
does not make a note good.

## Operating window

* Use a PostgreSQL database with the notes migration and the instance's
  own S3-compatible store. Use the same endpoint, region, bucket, path style
  and prefix throughout. The store must support complete, consistent
  ListObjectsV2 listings, GETs and a single PUT per new file. Neither
  versioning nor conditional writes are required. Local disk isn't supported.
* Run alongside the server, with connection content deletion off everywhere.
  The command refuses if it is on. After a database rollback only, keep the
  server offline and **finish copying at least an hour before restarting**.
  Allow for requests already sent, even after a crash.
* From the first copy, connection and issue content deletions in that
  company cannot complete until a future change handles the files too.
  A note, shortening mark, file, or failed listing defers the job an hour.
  Do not change prefixes or remove notes to try to clear this hold.
* **Never run against a database restored from a backup made without
  `pg_dump`.** The other backup path cuts timestamps to milliseconds.
  Equality here includes PostgreSQL's microseconds. Keep the database
  backup and all the objects; neither is a substitute for the other.
* Provide `DATABASE_URL` and the server's ordinary storage configuration.
  Allow scratch space for all compressed files of one run, the proposed
  copy and its read-back. These are private, unnamed local files. Check
  that the proposed body fits the store's single-PUT limit.

From `server/`:

```sh
node_modules/.bin/tsx scripts/run-event-copy.ts copy
node_modules/.bin/tsx scripts/run-event-copy.ts copy --tries 50 --minutes 20 --days 3
node_modules/.bin/tsx scripts/run-event-copy.ts copy "$company" "$run"
```

Options are whole numbers. Defaults: up to 100 attempts, 60 minutes for
starting work, age 3 days (minimum 2, each day 24 hours). Finish an attempt
already started. Naming the company and run UUIDs limits selection, not the
final census. It allows retry of a reported run but does not force another
copy of a good run or override a hold.

The command considers terminal runs with a finish time. A verified event
copy counts only in the same company and store with a file name, the same
finish instant and the same next event sequence. Among the rest it takes
untried runs first, oldest finish first, then the least recent attempts,
breaking ties by finish and run ID. Each call walks forward from its last
position. A different kind of note, another store, an unknown log format,
insufficient age and a start less than ten minutes ago cost no attempt.
An automatic pass leaves reported runs alone.

The final stdout line is JSON. `tries`, `copied`, `reused`, `errors` and
`failures` describe this call. `withCopy` and `withoutCopy` cover all
finished runs; `reported` and `passedOver` are subsets of `withoutCopy`.
`byReason` partitions this same population, including `verified`,
`untried`, `changed`, `retry`, the hold reasons and the reports below.
A failed attempt can be under the recent-start hold. The command exits
nonzero for errors or outstanding reports; a fatal setup or database error
can return an error object instead of a census. Do not infer failure of
a commit from a missing reply. Check the census on the next call.

## What an attempt checks

It commits a database-clock start and store before listing the run folder.
The name is
`<company>/run-event-copies/v2/<run>/<start-in-epoch-microseconds>-<uuid>.jsonl.gz`.
The command lists *all* pages and stages every file, including unnoted ones,
before the first row snapshot. A broken list or GET fails the attempt.
There is no open database transaction during store requests.

The gzip body is still `paperclip.run-event-copy.v1`: header with run,
bounds, count and ordered column names and types, one JSON line per row
in sequence order with its SHA-256, then count and SHA-256 of the preceding
bytes. Values are PostgreSQL text or null. Identical compressed bytes prove
a match directly. Otherwise the command validates the stream through its
footer and compares ordered whole rows over the file's own columns.
An ID and sequence number alone are never proof.

* `file_unreadable`: bad or unknown file, including a damaged trailer.
* `columns_differ`: a file column is missing or has changed type.
* `rows_lost`: the current rows do not include every old row unchanged.

Any report prevents verification, even alongside an exact match. Leave
every file in place. Investigate before a named retry. If all files are
subsets, reuse a complete match or write a new file beside them (including
when the table has an extra column). The database clock immediately before
PUT sets the remaining part of ten minutes since start, including upload.
A timeout or crash can leave a file without a verified note. Do not clean
it up: the next eligible attempt can adopt it.

Publication in a second consistent transaction locks the unchanged run,
checks the second sum and the whole staged read-back and conditionally
updates only this attempt's note. The note keeps its store and start even
after a failed attempt. A note cannot detect an in-place edit that leaves
finish and next sequence unchanged; this is why a restore needs the reset.

## After restoring an earlier database

While still offline and only for a `pg_dump` restore, use the original
store. Before running the command, mark all event-copy notes for recheck
with this one statement:

```sql
update heartbeat_run_event_copies set state='waiting', reason=null where kind='event_copy';
```

This includes reports, preserves starts and stores, and does not bypass the
ten-minute hold. Repeat passes as needed. Runs with no note are found from
the run table and their files from the store. Files for a run missing from
the database altogether stay untouched; the census cannot include that run.

For an independent comparison use a direct PostgreSQL session and the same
configuration. The scratch command stages the named file and restores into
a temporary table, **not** into the event table:

```sh
node_modules/.bin/tsx scripts/restore-run-event-copies.ts "$run"
```

It prints JSON per run and exits nonzero on any missing or unequal copy.
It compares the live rows, so a shortened run is intentionally different.

## Reading and putting back

Only a full event page for a marked run reads the file. Access checks,
payload decoding, span merging and redaction are the same as for ordinary
rows. On a failed read or checksum the page labels the remaining events
as incomplete. Conversation, reasoning and panel views use only the database.

The independent mark pins the original file and the digest of the remaining
rows. Do not reset marks. Even with a missing note, copying can only recheck
a marked run against these two digests, never upload the short form.
To undo shortening, with the original store and a direct database session:

```sh
node_modules/.bin/tsx scripts/run-event-copy.ts put-back "$company" "$run"
```

This locks the run, checks both digests, restores missing events and full
payloads, and clears the mark only if the resulting sum is the original.
A changed retained row, wrong store, changed columns or unreadable file
fails closed. Later receipts at or above the saved sequence stay in the
database, appear after the file's events and survive restoration. Such a
run is held out of copying as `shortened_run_changed` until put back.
No command removes an object.

## Shortening (manual, off by default)

Do not apply until independent review and the applicable data retention
and store access approvals are complete. Use the same direct PostgreSQL
session and store settings as for put-back. Never schedule this as part of
the server, and do not enable content deletion on another process.

```sh
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" "$run" "$another"
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" --limit 10
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" --limit 1 --archive-check "$manifest" --apply
```

One company UUID and either a list of run UUIDs or a positive limit up to
10,000 are mandatory. Selection is oldest finish first. Without `--apply`
the command reads and compares, returning proposed counts and whether
the external check was supplied. It never writes persistent event data.
With `--apply`, the command also requires a local JSON array from a trusted
independent comparison against a second, protected archive. Each entry
has `companyId`, `runId` and `contentSha256`: the lowercase SHA-256 of the
header and all row lines, including line feeds, in the format above.
The comparator must confirm **every column of every row** against that
archive before issuing the entry. The manifest is an operator-supplied
attestation, not a signature or another backup. Do not export checks from
the copy table. No archive credentials are needed by the server. A limit
with `--apply` selects only runs in that manifest.

Only settled runs that ended at least `--days` days ago (14 unless you say
otherwise, never fewer than 3) with a verified copy and a closed
task qualify. A pending question, approval, wake, recovery, monitor,
dependent task or active execution can hold them back. The latest two
runs of a conversation wait until the task has been quiet for as many days
for that agent. Do not change dates to bypass this hold.

The number of days decides how large the event table stays: it always holds
that many days of whole events, and only the short form of the rest.

Each run has its own transaction. After a private download, the command
locks the run and its events, checks eligibility and both sums again,
and computes the reduced form. It omits reasoning drafts, successful
performance spans and progress between a matching start and completion.
It clips strings in tool inputs, results, subjects, outputs and session
base instructions to 300 characters. Encoded NULs, submitted prompts,
answers, final reasoning and the run's sequence counter stay intact.
An empty result is never applied. A change to the compact work list
rolls the transaction back. The shortening mark and both checksums
commit with the changes. After an interrupted batch, inspect the marks;
already shortened runs will not be selected again.

Full pages still use the file. Searching only the event table no longer
finds text present solely in omitted rows or clipped suffixes. For an
unavailable file the reduced page is labeled `archiveUnavailable`.
