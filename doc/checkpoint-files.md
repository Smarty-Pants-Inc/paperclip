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
node_modules/.bin/tsx scripts/checkpoint-files.ts restore "$company" --archive-check "$manifest"
node_modules/.bin/tsx scripts/checkpoint-files.ts tidy "$company"
```

`dry` walks batches of 500 headers and reports eligibility. `move` reads
**only** the supplied company’s list, even for a preview. No uploads or row
changes without `--apply`. Only a closed task and a settled successful run
can qualify. The age defaults to three days (minimum two); task and session
must both be quiet. Runs with a recovered execution failure or a finalizer
failure code are excluded even when marked successful. The header is never
moved or rewritten. An unproved recovery, an unaccounted warm owner, a record
above 4 MiB or a journal above the 64 MiB inspection bound stays in the
database. A refused entry is named, following entries are still tried and
the command exits nonzero. The store must support listing, a single PUT per
piece, and a verified read of an existing conversation backup.

## When the former servers have stopped

By default a warm writer needs a matching close receipt. An expired lease
is not proof: the old process may still save. If all server processes that
started before a known instant have exited, an operator can confirm that
fact on a preview and again on the actual move:

```sh
node_modules/.bin/tsx scripts/checkpoint-files.ts move "$company" --archive-check "$manifest" --servers-ended-before "$cutoff"
node_modules/.bin/tsx scripts/checkpoint-files.ts move "$company" --archive-check "$manifest" --servers-ended-before "$cutoff" --apply
```

Use the **start of the first new server**, not the time the last old
server exited. A server without a registration, lease or identifiable
database connection can still be invisible. Confirm on the hosts themselves that every older process
has exited before supplying this time. Use UTC, e.g. `2026-01-01T00:00:00Z`
(up to six fractional digits).

The command refuses a future time. Before contacting storage and again
before each swap it counts servers started strictly before the cutoff.
It uses the writing-key check's inventory: server registrations, open
server connections (even idle ones) and live work or dispatch leases
for unregistered boots. Registration can be late: an earlier controller
or run start on the same boot also counts. There is no grace period for
this check. A recent connection or lease alone cannot prove when the
process started: an older server can reconnect. A live boot without a
key registration therefore also stops the batch, even if it first
appears during upload. Completed swaps are not undone. An expired lease
does not establish that a process exited.

The command prints the operator's confirmation and includes it in the
summary. This offers an alternative only to the close receipts. There must be no
unfinished work. For this alternative, all recorded server starts for this
run and later runs of the session must be at least five seconds before
the cutoff, to allow for imprecise process timestamps. Every checkpoint
row's last write must be strictly before the cutoff. A missing server
record contributes no start time.
These checks run again under the session lock before the swap.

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
cannot authorize a move. An instance that has never begun a key change
has no registry entry; this version refuses to move there.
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
and explicit removals. Supply the original comparison file to restore only
its listed runs for one company. The digest is validated for format, not
compared with the new ciphertext. Already restored runs are safe to list
again. Failures are named; `stillMoved` counts only listed markers. Without
a file, restore keeps its original scope. Before rollback to an older
server, stop all movers, restore everything and require no remaining markers. `tidy` only lists candidates:
database backups can still need an apparently orphaned file.

Starts prefetch the latest successful writer for the selected session, not
an abandoned conversation or every historic checkpoint.
A reader that learns an older run from a journal requests that exact run
outside the projection transaction. A slow prefetch releases dispatch after
one second; the original queued message is reconsidered when the job ends.
After admission the opening wait ends after ten minutes at most, with a
notice to retry and without replacing the saved session.
