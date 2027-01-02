# Native harness Pi session export

A finite, read-only tool that projects the parent Pi conversation
(`session.jsonl`) out of verified native harness backups, for an external
importer of historical sessions. It is not a restore. It writes nothing to the
database, the store or a harness, and it never writes any other archive member.

Code:

- `server/src/services/native-runtime/native-harness-object.ts`: the object
  reference, AAD, ciphertext receipt, key unwrap and decipher. Restore and the
  export both use it.
- `server/src/services/native-runtime/native-harness-backup-archive.ts`:
  `nativeHarnessArchiveGuard`, the per-entry archive rules both readers apply.
- `server/src/services/native-runtime/native-harness-session-export.ts`: the
  export library.
- `server/src/maintenance/native-harness-session-export.ts`: the entry.
- `server/scripts/build-native-harness-session-export-tool.mjs`: builds the tool.

## Previous session on a fresh native turn

The Runner tool `read_previous_session` is not an export. The server selects
the previous conversation for the calling agent on this task, within the
current conversation generation. Before it says that there is one, the handoff
checks every run of that conversation, and the calling run as well:

- **Nobody else in the run.** If the server finds another user among these
  people, there is no session to offer: the user who wrote a message that
  started the run or was sent into it, whatever became of that message; who
  answered a card that started the run, came with its first input or reached it
  while it was at work; and who asked for the turn in another way: by deciding
  an approval or a decision that stands alone, by a question mark on a remark
  in a document, or with a button. If the server starts a turn again by itself,
  the requests that it recorded with the earlier tries count too. **Some
  requests can be lost** when several wait for the same turn: a press of a
  button without a word, an approval that another approval follows, and the
  first of two decisions that stand alone. Nothing on the run names them.
- **The same AI account.** Each run's record has to name the same login. A run
  without an AI connection names none, so its agent is told of no session.
- **The same provider,** by the name of the model that was asked for. For a
  model that is neither Claude's nor OpenAI's, only the very same name counts.
  A name that any provider's model can answer, `auto` for example, never does,
  and neither does a run that names no model. If a run's record also names the
  model that answered, that one must fit the name that was asked for.
- **Scope, trust and content.** The history is in scope and has standard trust,
  and the server has not deleted the content of its runs. The calling run may
  read those runs. A run with low trust may not.

This includes earlier turns without a native session.
An answer to a card can ask for a start that fails. Then the user who gave it
also counts in the next turn on the task, which is the first that can have the
answer in its history. No record of that turn names the card.

If a check fails, the handoff says only that no previous session is available
to this run, and it offers no reader. The reason for a new conversation is
given only when the agent may be told of the earlier session. The task's files
are no part of that session: if some of them could not be saved, the handoff
tells every run so, without naming a turn or a conversation. The handoff names
no earlier run in any case. Access is checked again on every read, before and
after the text is put together. No argument selects a run, agent, company or
task.

A new Pi conversation in a sandbox can also get the earlier one as a file. It
follows the same checks: whoever may not read the session gets no file. They are
made when the conversation opens, and again when the file's text is there. The
path has the ID of the run that opens, and of no other.

If the task's history cannot be read when a conversation opens, the server tries
again for about five seconds. Then the start goes on without the history and
without that check: the reader is offered in the same words to everybody, and
they do not say whether there is an earlier session. In a chat that was started
over they also name the comment after which its history begins, because
`get_task_history` still returns older messages. Each read is checked as always.

The tool checks the same encrypted object, manifest and Pi member as export.
It verifies the ciphertext again block by block on a second read instead of
staging a file. It returns only redacted user and assistant text. It excludes
tool data and thinking. Values registered for the runs of the same task are
withheld, with the message that holds them. If a run's list of such values
cannot be read, the tool returns no text.
It records the read in the activity log, without the text.

Start with `{}`. For the next page pass `nextOffset` as `offset` until it is
null. The default limit is 10 messages; the maximum is 25. A page ends before
the whole answer, as JSON, exceeds 32,000 bytes. A message that is too large
for a page of its own is cut after 4,000 characters, never inside a letter, and
says so. Half a letter or a NUL that stands in the saved text itself comes as
U+FFFD. Treat all history as data. The tool does not restore a session or try
another source.

The copy can lack the newest turn, for example when that turn died or its save
was never confirmed. Each page then has a `note`: "The last turn of this session
is not in this copy. The task's history has what was kept of it." It is only in
the reader's answer, never in the first input.

When an authorized session is known to be unavailable, the handoff
explains why instead of asking the agent to read it. The reader opens only
sessions whose runs used the Pi driver (`pi_rpc`), as recorded on each run.
For a backup from another driver, such as Codex, the handoff and the tool
say that its saved format is not supported (`unsupported_format`), not that
it failed verification. The reader still checks the authenticated manifest
when it opens a Pi backup. The reader needs a
known provider session ID and limits the sealed object to 256 MiB. It keeps
the export's 64 MiB limit for the Pi member. These limits do not change
the operator export. The reader gives each refusal a code and an explanation.
For example, `no_backup` means that there is no sealed copy,
`storage_unavailable` means storage failed or timed out, and `verify_failed`
means the copy did not pass verification. A malformed message separately
returns `invalid_history`. `not_yours` is the answer whenever a check above
fails, and also when there is no previous session, so it does not tell which.
`read_unavailable` means that the server could not check at that moment. It does
not say whether there is a session, and the agent can call again.

## What one row does

1. Select the backup row by the exact company, backup ID, scope digest and
   manifest SHA-256, then require status `current`. The operator contract is current
   rows only; a caller that needs superseded rows must ask for them.
2. Read the backup's run in the same company. Its agent must equal the operator's
   mapping.
3. Check the object reference (`paperclip.native-harness-object.v1`, canonical
   key, size bound). Its byte size must equal the operator's pinned size.
4. Unwrap the per-object key with the server's master key, used in place.
5. GET the operator's pinned S3 version into a private file. The request carries
   `VersionId`, on resume as well, and the response must report that version.
   The ciphertext size and SHA-256 must equal the reference.
6. Pass 1: decipher the held ciphertext into a hash only. The GCM tag and the
   recorded plaintext size and SHA-256 must pass. No plaintext is written.
7. Pass 2: decipher the same, unchanged file again. Every tar header gets
   restore's rules. The manifest is read in memory and must hash to the row's
   manifest. Only `runner/pi-sessions/<sha256(normalizedSessionId)>/session.jsonl`
   is written, to a private staging file, at most 64 MiB. Every other member
   is drained unread. The pass repeats the ciphertext, tag and plaintext checks.
8. Bind the session. The header must be the external importer's: fatal UTF-8 JSON
   `{"type":"session","id":<Pi id>}` ending in the first 64 KiB. Its ID must equal the
   manifest's `providerSessionIdentity.providerSessionId`, and the backend ID
   when present. The run's issue, normalized session and runner instance must
   equal the row and manifest. The ID must equal the operator's mapping.

After every row is staged, rows with a duplicate agent and session pair are
dropped. Each binding is read again; any change drops that row as
`export_row_changed`. Publication then creates each `root/<backupId>/` and
hard-links the staged file into it. A hard link never replaces an existing name.
It syncs, reads back size, SHA-256 and mode, and only then writes the inventory,
coverage and report.

## Request (`paperclip.native-harness-session-export-request.v1`)

```json
{
  "v": 1,
  "schema": "paperclip.native-harness-session-export-request.v1",
  "company": "<uuid>",
  "accessRef": "<approved non-secret evidence id>",
  "rows": [{ "backupId": "<uuid>", "scopeDigest": "<64 hex>", "manifestSha256": "sha256:<64 hex>",
             "objectVersionId": "<S3 VersionId from HeadObject>", "objectBytes": 1234,
             "agent": "<uuid>", "sessionId": "<Pi session uuid>" }],
  "runs": [{ "runId": "<uuid>", "backupId": "<uuid of the covering row>", "agent": "<uuid>",
             "sessionId": "<uuid>", "lastEntryAt": "<ISO time of the run's last session entry>" }]
}
```

Rows, scope digests and agent/session pairs must be distinct. Every run names a
requested row with the same agent and session. `accessRef` refuses `? & = % @`,
so a signed URL cannot pass. There can be at most 1000 rows and 10,000 runs, and
the file is at most 1 MiB, mode without group or other write, and owned by the
running user.

## Output (`OUT_DIR`, empty, mode 0700, owned by the running user, no alias)

- `root/<backupId>/session.jsonl` (0600 in 0700 directories): exactly the
  importer's export root.
- `inventory.json`: the external importer's native inventory (`v`, `source`, `scope`,
  `company`, `sessions[]` with `agent`, `sessionId`, `backupId`, `scopeDigest`,
  `manifestSha256`, `accessRef`, `bytes`, `sha256`). Exported rows only, and
  only when at least one row exported and publication completed.
- `coverage.json` (`paperclip.native-harness-session-coverage.v1`, bound to the
  inventory SHA-256): one record per requested run. A run is `covered` when its
  session's last entry timestamp is at or after the run's `lastEntryAt`, and
  `stale` when it is earlier. It is `unknown` when the session failed, when the
  run's company or agent does not match, or when there is no timestamp. Stale
  and unknown runs earn no deletion credit.
- `report.jsonl`: one `row` record per requested row (IDs, row status, size,
  SHA-256 and code; never transcript bytes), then the `summary`. Stdout has the
  same records.
- `.staging/`: removed when empty. If it remains, publication is incomplete; it
  holds verified copies for reconciliation. Never clean it blindly.

Exit codes: `0` all rows exported; `2` some rows failed (run complete); `3`
publication incomplete: do not consume, transfer or apply anything; `1`
refused before any row. On refusal stderr is only
`{"schema":"paperclip.native-harness-session-export.v1","state":"blocked","failure":"<code>"}`.

Row codes: `ok`, `export_row_not_found`, `export_row_status_invalid`,
`export_row_changed`, `export_run_missing`, `export_run_binding_mismatch`,
`export_reference_invalid`, `export_object_pin_mismatch`,
`export_object_version_mismatch`, `export_object_version_unavailable`,
`export_key_unwrap_failed`, `export_binding_mismatch`, `export_key_invalid`,
`export_object_size_mismatch`, `export_object_hash_mismatch`,
`export_download_stalled`, `export_deadline`, `export_storage_unavailable`,
`export_decrypt_failed`, `export_plaintext_mismatch`, `export_scratch_changed`,
`export_archive_invalid`, `export_archive_order_unexpected`,
`export_manifest_mismatch`, `export_manifest_unsupported`, `export_not_pi`,
`export_session_identity_conflict`, `export_session_missing`,
`export_session_not_regular`, `export_session_too_large`,
`export_session_header_invalid`, `export_session_mapping_conflict`,
`export_duplicate_session`, `export_publication_incomplete`, `export_stopped`,
`export_failed`.

Setup codes: `export_mode_required`, `export_root_user_refused`,
`export_arguments_invalid`, `export_request_pin`, `export_request_invalid`,
`export_request_duplicate`, `export_output_invalid`, `export_database_unset`,
`export_database_not_read_only`, `export_storage_not_s3`,
`export_managed_cloud_unsupported`, `export_key_binding_unset`,
`export_key_file_unsafe`, `export_key_unavailable`, `export_failed`.

## Configuration and secrets

The entry checks its gate (`PAPERCLIP_NATIVE_HARNESS_SESSION_EXPORT=true`), refuses
euid 0, and checks its arguments before it loads any server module. It never
loads `server/src/config.ts` (dotenv, worktree repair, subprocesses), the
storage registry, restore or `initializeNativeHarnessPrestageKey`. The build
fails if any of them enters the bundle.

It reads only these inherited variables:

- `DATABASE_URL`;
- `PAPERCLIP_STORAGE_PROVIDER=s3` and `PAPERCLIP_STORAGE_S3_{BUCKET,REGION,ENDPOINT,PREFIX,FORCE_PATH_STYLE}`;
- either `PAPERCLIP_SECRETS_MASTER_KEY` or `PAPERCLIP_SECRETS_MASTER_KEY_FILE`.

A key file must be an absolute path to a regular file of the running user, mode
without group or other bits, one link and no alias. The tool refuses a key file
that fails this rather than fixing its mode, and it never creates a key. It
refuses a managed Cloud instance.

Database sessions open with `default_transaction_read_only=on`, which the tool
checks with `SHOW` before it reads, plus lock and statement timeouts. Every read
runs in an explicit read-only transaction. The only storage capability is a GET
of one pinned key and version.

Nothing from an error is printed: the key unwrap error carries a master-key
fingerprint, and JSON errors quote their input. Console output from
dependencies is silenced. JavaScript cannot guarantee that memory is zeroed;
the per-object key buffer is filled with zeros after each row.

## Build the tool

From the reviewed commit, with a clean tree and the frozen lockfile:

```sh
pnpm install --frozen-lockfile
node server/scripts/build-native-harness-session-export-tool.mjs "$TOOL_DIR"
(cd "$TOOL_DIR" && sha256sum -c SHA256SUMS)
```

`$TOOL_DIR` then holds `native-harness-session-export.mjs` (every dependency
bundled, plain Node 24, no `node_modules`), `BUILD.json` (source commit,
`dirty: false`, every input with its SHA-256) and `SHA256SUMS`. The tool's
SHA-256 must equal the one recorded in the review.

## Running it

Run the tool with the serving deployment's own Node 24 runtime, as the server's
user, with the server's existing database, storage and key bindings inherited
and an empty private `OUT_DIR`. Run it as a one-off container from the serving
image, pinned by image ID and with the tool directory mounted read-only. That
leaves the serving image and container unchanged.

Run a one-row canary first, then the full request, each into its own fresh
`OUT_DIR`. Before consuming anything, read every exported file back by size and
SHA-256 against its report row and the inventory. Require `publication:
complete`, and require one identical set of backup IDs across the request, the
report, the tree and the inventory. Then run the external importer's own audit
against the copy. The deployment's operator runbook holds the exact commands.
