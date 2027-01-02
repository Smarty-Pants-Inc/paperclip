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
  Equality here includes PostgreSQL's microseconds. **Check the backup
  method before resetting notes: lost precision alone can make almost every
  run look like `rows_lost`, and the copier does not automatically stop or
  preserve the previous notes in that case.** Keep the database backup
  and all the objects; neither is a substitute for the other.
* Provide `DATABASE_URL`, the server's ordinary storage settings and
  the same local encryption provider and master key as the server. Back
  up that key separately. The commands never create one. As on the server,
  `PAPERCLIP_SECRETS_MASTER_KEY` takes precedence over the file; the file
  comes from `PAPERCLIP_SECRETS_MASTER_KEY_FILE`, then
  `secrets.localEncrypted.keyFilePath` in the instance config, then the
  instance default. Use an owner-only key file.
* Before any store request, note or event change, the commands (including
  the scratch comparison) check their **writing** key against the newest
  entry in `secrets_master_keys` and every live server. Opening an older
  checkpoint is not proof: a read-only key could do that. The command uses
  the verified writer for the whole batch. A missing key
  (`master_key_unavailable`), empty or mismatched registry
  (`master_key_unverified`), or a live server with a different or unknown
  writer (`server_key_mismatch`) causes exit 1 without any changes.
  An instance that has never begun a key change has no registry entry:
  these commands will not run there. Do not populate the registry by hand.
* Do not run commands during a key change. An idle server can still be
  detected through its database connections. Let all old servers finish
  and use the new key for writing, with the previous one for reading.
* Allow scratch space for the prior object, proposed
  copy and read-back. These private, unnamed files contain only sealed
  bytes; decoded rows and gzip bytes are never spooled to local files. Check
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
copy counts only in the same company and store with a sealed file name,
a wrapped key, the same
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
The stored key is
`<prefix>/<company>/run-event-copies/sealed/<run>/<start-in-epoch-microseconds>-<uuid>.jsonl.gz.sealed`.
Trim whitespace and leading and trailing slashes from the configured S3
prefix. If empty, omit it and the following slash. The database object key
starts at the company UUID; do not prepend the prefix twice.
The command lists all pages before the first row snapshot. It reads only
the sealed object for which the database holds the address and wrapped key.
Unsealed files and unkeyed uploads cannot count. A broken listing, missing
keyed object or failed GET fails the attempt. There is no open database
transaction during store requests.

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
A timeout or crash before publication can leave a file without a key.
The next eligible attempt ignores that object without reporting a mismatch
and writes under a fresh name if necessary. No file is overwritten.

Publication in a second consistent transaction locks the unchanged run,
checks the second sum and the whole staged read-back and conditionally
updates only this attempt's note. The note keeps its store and start even
after a failed attempt. A note cannot detect an in-place edit that leaves
finish and next sequence unchanged; this is why a restore needs the reset.

## Sealing and master key rotation

First gzip, then seal with a fresh random 32-byte key per object. The
stored bytes are a 12-byte random nonce, 16-byte AES-256-GCM tag and
ciphertext, in order. The associated data is the UTF-8 encoding of
`companyId + "/" + runId + "/" + objectKey`, where `objectKey` is the full
database name (including the company, not the store prefix). The wrapped
plaintext is the raw 32-byte SHA-256 of that associated data followed by
the 32-byte object key. The local encrypted provider wraps it in its usual
`local_encrypted_v1` material. Authenticate before decompressing. A wrong
binding, key or tag refuses restoration and makes the page use the labeled
database fallback. No key or payload belongs in diagnostics.

The copy transaction publishes the address and key together. Shortening
copies both to the independent mark in the transaction that changes the
events. The mark alone is sufficient to read and restore. **On master key
rotation rewrap both JSONB columns**, including entries not currently
verified and marks with no corresponding copy note:

* `heartbeat_run_event_copies.wrapped_key` (where not null)
* `heartbeat_run_event_shortenings.wrapped_key`

Pause writers for rotation. Rewrap the same 64 bytes under the new master
key. Do not change the binding, checksums, object names or stored bytes.

## Reproducing the opened file and its checksums

The authenticated plaintext is **one gzip member** containing UTF-8 without a byte-order mark.
Use compact JSON, in the exact field order below. End **every** line, even
the footer, with one LF byte (`0a`), never CRLF. Hash the uncompressed
bytes. Write all SHA-256 digests as lowercase hexadecimal.

1. **Header**: `form` (the string `paperclip.run-event-copy.v1`), `companyId`,
   `runId` (canonical lowercase UUID strings), `count` (integer), `firstSeq`,
   `lastSeq` (minimum and maximum integer sequence numbers), `columns` (an
   array of objects, each with `name` then `type`). For an empty run write
   count 0, **both bounds null**, the usual columns and no event lines.
2. **Event lines**, in ascending numeric `seq` order:
   `{"sha256":"<row digest>","row":<array>}`. Hash just the UTF-8 JSON text
   of the array **including the brackets**, not the envelope or LF.
3. **Footer**: `{"count":<integer>,"sha256":"<content digest>"}`. The count
   repeats the row count. For `contentSha256`, hash the complete header and
   event lines, including their envelopes and LFs, **excluding the entire
   footer**. The uncompressed byte count includes the footer and its LF.

Read all rows of the specified company and run in one PostgreSQL snapshot.
Use these settings for the text conversions:

```sql
SET LOCAL TimeZone = 'UTC';
SET LOCAL DateStyle = 'ISO, MDY';
SET LOCAL IntervalStyle = 'postgres';
SET LOCAL extra_float_digits = 1;
SET LOCAL bytea_output = 'hex';

SELECT attname::text AS name, format_type(atttypid, atttypmod) AS type
FROM pg_attribute
WHERE attrelid = 'heartbeat_run_events'::regclass
  AND attnum > 0 AND NOT attisdropped
ORDER BY attnum;
```

For a new file take the column order and exact type spellings from this
query (for example `timestamp with time zone`, not `timestamptz`). For an
existing file use **its** order, checking each name and type against this
query. Write the header and footer with compact `JSON.stringify` encoding.
For each event build the array in PostgreSQL as
`to_json(ARRAY[e."id"::text, e."company_id"::text, ...])::text`, substituting
the entire ordered list of quoted column identifiers. Use the resulting
text verbatim, not as a quoted string. SQL NULL becomes JSON `null`; all
other entries are JSON **strings**, including integers, timestamps with
their stored precision and the original PostgreSQL text of JSONB. Do not
parse and reformat payloads or decode escaped zero characters first.

For a byte-level check, feed authenticated gzip bytes through standard
input, not an unsealed temporary file. This prints the content digest
after checking the row digests and footer (Python 3):

```python
import gzip, hashlib, json, sys

digest = hashlib.sha256()
with gzip.GzipFile(fileobj=sys.stdin.buffer, mode="rb") as stream:
    header = stream.readline()
    digest.update(header)
    count = json.loads(header)["count"]
    for _ in range(count):
        line = stream.readline()
        row = line.split(b',"row":', 1)[1][:-2]  # remove } and LF
        assert line.endswith(b'}\n')
        assert hashlib.sha256(row).hexdigest() == json.loads(line)["sha256"]
        digest.update(line)
    footer = stream.readline()
    assert footer.endswith(b'\n') and not stream.read(1)
    assert json.loads(footer) == {"count": count, "sha256": digest.hexdigest()}
print(digest.hexdigest())
```

This checks the bytes, not whether they match the independent archive.

## After restoring an earlier database

While still offline and only for a `pg_dump` restore, use the original
store. Before running the command, mark all event-copy notes for recheck
with this one statement:

```sql
update heartbeat_run_event_copies set state='waiting', reason=null where kind='event_copy';
```

This includes reports, preserves starts and stores, and does not bypass the
ten-minute hold. Repeat passes as needed. Runs with no note are found from
the run table. A mark can renew the note; otherwise a fresh copy is needed.
Files for a run missing from the database stay untouched.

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
Only the file's columns participate in both sums and the page read. New
columns get their database defaults on reinserted rows; existing rows
keep their newer values. A missing file column, changed type, changed
retained event, wrong store or unreadable file blocks restoration.

Later receipts at or above the saved sequence survive restoration unless
they repeat a removed event's source key. In that case the original wins
only if every file field except database `id`, `seq` and `created_at` matches.
A different event with either source key causes `replay_conflict` and no
change. A run with later receipts is held out of copying as
`shortened_run_changed` until put back.
No command removes an object.

## Shortening (manual, off by default)

Do not apply until independent review and the applicable data retention
and store access approvals are complete. Use the same direct PostgreSQL
session and store settings as for put-back. Never schedule this as part of
the server, and do not enable content deletion on another process.

```sh
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" "$run" "$another"
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" --days 3 --max-content-mb 30 --limit 10
node_modules/.bin/tsx scripts/run-event-copy.ts shorten "$company" --limit 1 --archive-check "$manifest" --apply
```

One company UUID and either a list of run UUIDs or a positive limit up to
10,000 are mandatory. Selection is oldest finish first. By default a run
over 30 MB of **uncompressed** content stays whole: every page would have
to read the whole file. Use `--max-content-mb` with a positive whole number
(1 MB = 1,000,000 bytes) to change the ceiling. Oversized runs are excluded
before the limit is applied.

Each attempted run gets a `results` entry with its `runId` and `outcome`.
A refusal includes a `reason`, does not undo earlier successes and does not
stop subsequent attempts. Any refusal makes the final exit code 1; the
top-level `reason` gives the first failure. Named runs that cannot be taken
are also reported and make the exit code 1, even on preview. Unknown and
out-of-company IDs both report `run_unavailable`. Invalid options or an
unreadable manifest stop the command before any attempt.

Without `--apply`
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
with a manifest selects only runs listed in it, on preview and apply alike.
Every listed ID gets a result. Holds do not consume the limit; after the
requested number of eligible attempts, further runs are reported as
`limit_reached`. These omissions also give exit code 1. With explicit
positional IDs the manifest remains proof only, not an extra request.

Only settled runs that ended at least `--days` days ago (14 unless you say
otherwise, never fewer than 3) with a verified copy and a closed
task qualify. A pending question, approval, wake, recovery, monitor,
dependent task or active execution can hold them back. A running, queued
or retrying session also holds its runs on other tasks in the same company.
The last two runs wait for the same quiet window, including use of the
session on another task. With `--days 3`, both the minimum age and the
quiet window are 72 hours. Do not change dates to bypass this hold.

Unlike reading and putting back, shortening requires **all current columns**
in the file. On `copy_missing_columns`, no events change. With `--apply`
the note returns to waiting with its previous address and key intact.
After the normal hold, run `copy` again, obtain a new independent comparison
for the expanded schema and retry. Preview does not change the note.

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
