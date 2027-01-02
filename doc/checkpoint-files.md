# File-backed runner checkpoints

Manual operations only. Run from `server/` with the instance database URL,
encryption key and S3 configuration. The server never schedules movement.
Do not apply before the operator has authorized the removal and every server
(including rollback versions) supports file-backed reads.

```sh
node_modules/.bin/tsx scripts/checkpoint-files.ts dry "$company" --days 3
node_modules/.bin/tsx scripts/checkpoint-files.ts move "$company" --archive-check "$manifest"
node_modules/.bin/tsx scripts/checkpoint-files.ts move "$company" --archive-check "$manifest" --apply
node_modules/.bin/tsx scripts/checkpoint-files.ts check "$company"
node_modules/.bin/tsx scripts/checkpoint-files.ts restore "$company"
node_modules/.bin/tsx scripts/checkpoint-files.ts tidy "$company"
```

`dry` walks batches of 500 headers and reports eligibility. `move` reads
**only** the supplied company’s list, even for a preview. No uploads or row
changes without `--apply`. Only a closed task and a settled successful run
can qualify. The age defaults to three days (minimum two); task and session
must both be quiet. Runs with a recovered execution failure or a finalizer
failure code are excluded even when marked successful. The header is never
moved or rewritten. An unproved recovery, an unclosed warm owner, a record
above 4 MiB or a journal above the 64 MiB inspection bound stays in the
database. A refused entry is named, following entries are still tried and
the command exits nonzero. The store must support listing, a single PUT per
piece, and a verified read of an existing conversation backup.

## Independent comparison

The operator supplies a local JSON array of 1–10,000 objects with
`companyId`, `runId` and `contentSha256`. This is an attestation, not a
signature. A separate process must compare every column of every row against
a protected second archive before issuing an entry. The move command does
not create that list or need access to that archive.

Use lowercase SHA-256 of the following UTF-8 stream, including the **header**
and the final LF. Order by `part COLLATE "C"`. Emit one compact JSON array
per row using JavaScript `JSON.stringify`, then LF:

```text
[company_id,issue_id,run_id,part,updated_at,material]
```

All six entries are strings. Use lowercase UUIDs, UTC time in
`YYYY-MM-DDTHH:mm:ss.ffffff` (six digits, no suffix), and PostgreSQL
`material::text` exactly, not parsed JSON. No other envelope, BOM or spaces.
A later save invalidates the old comparison. The digest describes the
**source** ciphertext, not a stable identifier for a restored journal.

Never run `move` while the master key is being changed. Both preview and
apply check the configured writing key against the newest registered key
and every live server before accessing the store. Missing, unverified or
disagreeing writers stop the batch with exit 1 and the same reason codes
as [the event commands](run-event-copies.md). A key retained for reading
cannot authorize a move.
After a key change, enable reads of the previous key and writes with the
new key before moving anything. Keep the write key stable throughout the
batch. `move` reseals each non-header record and wraps the file key with
the current writer. Read-back compares the original and archived bytes
after decryption, plus each part name, timestamp and source revision.
The header stays in the database and requires normal key rotation.
Existing files are not rewritten by this command. Before retiring the old
master key, restore every run moved under it: each enclosed record is also
sealed with that key, so rewrapping the file key alone is not enough.
Do not retire a key while any retained header or record still requires it.

## Recovery

Each move has a new ID and a new random key. The sender keeps only a random
share across storage calls; it needs the original live encrypted header to
derive the key for each local operation. It reads back and checks each
piece before a short, version-fenced swap. An interrupted attempt can leave
unreferenced sealed files, not a partly moved database journal. After a lost
commit reply inspect the run before proceeding. `check` verifies live files
without restoring. `restore` is restartable and preserves newer loose rows
and explicit removals. Before rollback to an older server, stop all movers,
restore and require no remaining markers. `tidy` only lists candidates:
database backups can still need an apparently orphaned file.

Starts prefetch the latest successful writer for the selected session, not
an abandoned conversation or every historic checkpoint.
A reader that learns an older run from a journal requests that exact run
outside the projection transaction. A slow prefetch releases dispatch after
one second; the original queued message is reconsidered when the job ends.
After admission the opening wait ends after ten minutes at most, with a
notice to retry and without replacing the saved session.
