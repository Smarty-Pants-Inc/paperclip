# Workspace storage

Managed-cloud storage, managed environments, remote workspace storage, run evidence, and volume-free servers.

## Managed cloud prerequisites

A nonblank Cloud tenant token or the presence of `PAPERCLIP_MANAGED_CONFIG`
selects the managed-cloud profile. A supplied blank or invalid managed feature
document refuses startup. Without either signal, the instance remains self-hosted.
The managed profile also requires:

- `PAPERCLIP_STORAGE_PROVIDER=s3` or `storage.provider: "s3"` in the canonical
  database snapshot. An invalid explicit environment value refuses startup even
  if the snapshot selects S3.
- An explicit nonblank `PAPERCLIP_STORAGE_S3_BUCKET` or `storage.s3.bucket`.
  The self-hosted `paperclip` bucket default does not qualify. The region defaults
  to `us-east-1`; an explicit blank region refuses startup. An optional endpoint
  must be an HTTP(S) URL without embedded credentials.
- An external PostgreSQL URL from the environment `DATABASE_URL`.
  The managed profile never falls back to embedded PostgreSQL.
- A stable `PAPERCLIP_SECRETS_MASTER_KEY` supplied by the deployment secret store.
  Use the same value across replacements. The existing provider accepts 32-byte
  base64, 64-character hex, or a raw 32-byte UTF-8 string. A key file alone does
  not qualify because a replacement web server may not have that file.

Bootstrap validates the environment database URL and encryption master key before
opening the database or creating local state. Effective storage validation follows
canonical snapshot resolution, before signing keys, first-party Telemetry or app
construction. Raw canonical rows and legacy S3 imports cannot obtain a missing
bucket from schema defaults. Already-stored nonblank bucket values remain
canonical, including the deliberate name `paperclip`; prior normalization cannot
reliably establish their original provenance.
It does not contact S3 or verify credentials, bucket access, database connectivity,
or that a key matches existing encrypted data. Operators must qualify ordinary
S3 put/read/delete with deployment credentials and preserve the existing key.
AWS credentials continue to use the provider's normal SDK credential chain.
Local and self-hosted storage and key-file defaults remain unchanged.

These are prerequisites for shared storage and secrets. They do not establish
that the whole web server is disposable or that all execution and recovery paths
survive web-server replacement. Run-log/trace storage and producer retention are
separate changes.

## Managed environments

The `environments` list in `PAPERCLIP_MANAGED_CONFIG` declares instance-level
environments that boot provisions and tenants cannot edit. It holds at most one
sandbox entry (no `driver`, or `driver: "sandbox"`) and any number of
`driver: "plugin"` entries. A plugin entry names a plugin by its manifest id
(`pluginKey`) and one of its environment drivers:

```json
{
  "name": "Remote Host",
  "description": "Runs the agent on a remote host",
  "driver": "plugin",
  "pluginKey": "example.remote-host-plugin",
  "driverKey": "tasks",
  "driverConfig": {},
  "instanceDefault": true
}
```

Names and `pluginKey`–`driverKey` pairs must be unique, `driverConfig` must not
contain secret-like keys, and `instanceDefault` is allowed on at most one plugin
entry and never on the sandbox entry. Any other key refuses startup. `plugins.autoInstall`
holds catalog keys, not manifest ids, so boot also refuses to start unless an
auto-installed bundled or distribution catalog entry installs the entry's
`pluginKey`.

Boot validates the driver config through the plugin, marks the row
`managedPluginEnvironment: "<pluginKey>:<driverKey>"`, and adopts an existing
unmarked row for the same plugin and driver. While the plugin is down, the row is
archived; it comes back when the worker is ready. Removing an entry never archives
its row.

Boot fills the instance default only when it is unset, names the local
environment, or names a deleted one. A plugin entry with `instanceDefault` fills
first, right after its ensure; then, under `enableManagedSandboxOnly`, the
managed sandbox fills. So a new instance gets the plugin environment, and an
existing instance keeps the default it already has. If the plugin is down at a
new instance's first boot, the managed sandbox fills the default instead, and the
plugin environment does not replace it later. Recovery after boot never fills.
Like an admin's default write, the plugin fill declines while an active agent
that follows the default has not been prepared by that plugin; the managed
sandbox then fills as usual. The fill locks the default row and rechecks it, so a
concurrent boot or admin write is never overwritten. A filled default is an
ordinary set value: nothing reverts it when the mode is later turned off, and an
admin can change it in instance settings.

`server/src/services/managed-config-capabilities.json` lists the managed-config
capabilities a release supports, for the control plane to read at a release
commit. It must equal `MANAGED_CONFIG_CAPABILITIES` in `managed-config.ts`
(`managed-config-capabilities.test.ts` checks this), and the parser accepts plugin
entries only while that list includes `pluginEnvironments`. When sending a plugin
environment, include `runnerLifecycleMode` only if the target release also lists
`pluginEnvironmentRunnerLifecycleMode`.


## Experimental native remote workspace storage

`experimental.remoteWorkspaceStorageEnabled` is a managed feature, on by default
for Cloud and self-hosted instances. New Paperclip Runner sandbox workspaces
enroll automatically when durable storage is configured and the fresh source is
supported. Existing host workspaces and configured local folders retain their
legacy behavior until explicitly imported; the default does not convert them.
The local, SSH, and plugin environment drivers, legacy adapters, and Dot keep
their existing paths.
An explicit stored `false` disables new enrollment, and a managed setting takes
precedence over the stored choice. Enrolled workspaces retain remote authority
when enrollment is disabled; losing a storage prerequisite fails their admission
instead of falling back to a controller checkout.

A fresh sandbox clone of a network Git remote (`https`, `http`, `ssh`, `git`, or
`user@host:path`) is a blobless partial clone (`--filter=blob:none`). It holds all
commits and trees but only the file contents that its checkout needs, so a large
history does not use the sandbox's per-command Git storage budget. Git fetches
other file contents from the origin when a command needs them. Agent commands
get the run's GitHub credential for these fetches through the managed launcher
(see `doc/execution-github-identity.md`). Snapshots keep the promisor remote. A local path or `file://`
origin is cloned in full, because a snapshot cannot keep a machine-local promisor.

A repository in the workspace that was fetched only in part is saved with the files, refs, index and objects it
has, also when its source was removed or exists only on that machine. Such a source is left out of the snapshot;
Git still reports the objects that were never fetched as missing after a restore. An object that the repository
had and lost, or a repository that Git cannot read, refuses the save on the first try, and the refusal names the
repository.

When a project configures a ref or an existing branch, the clone checks out only
that one. If the Git server supports filters, files that only the default branch has
are then not fetched. A server without filter support, and a local path or `file://`
origin, still send every file. A new task's other repositories are cloned while its
primary one is still being cloned, at most four at once with the primary included.
They wait in a private folder beside the task's folder, named at random for each
attempt, and are moved into place once the primary repository is there; every check
on a repository then runs in its final place. A recovery still prepares one
repository at a time.

After enrollment, roll back only to binaries that understand the same remote
workspace authority and saved-version format. Older local-only binaries are
unsupported rollback targets.

This mode requires an external PostgreSQL `DATABASE_URL`, configured S3 storage,
and the same encryption master key on every replacement server. The managed
profile requires `PAPERCLIP_SECRETS_MASTER_KEY` as described above. Self-hosted
instances may instead preserve their existing configured
`PAPERCLIP_SECRETS_MASTER_KEY_FILE` across replacements. An embedded database,
local-disk object storage, or a newly generated replacement key cannot provide
this durability contract. New workspaces continue through the legacy path when
these prerequisites are absent. Validate S3 put/read/delete and database access
with the deployment credentials before enrollment.
Snapshot expiry also needs `s3:ListBucketVersions` on the bucket and
`s3:DeleteObjectVersion` on the snapshot object prefix. S3-compatible endpoints
must support version listing. Retention verifies that every version and delete
marker is gone. Denied permissions and object locks keep a retry obligation.

The sandbox holds current working files. PostgreSQL records its location,
writer epoch, and committed snapshot; encrypted immutable snapshots live in S3.
S3 multipart uploads stream up to four parts concurrently. One producer reads
the source in order, and bounded stream buffers preserve backpressure. Failed
uploads cancel and settle their active requests before multipart cleanup.
Snapshot publication still requires full object hash and size verification.
Snapshot hashing, encryption, and decryption run on worker threads
(`server/src/storage/file-crypto-pool.ts`), so they do not hold the server's
thread. The Content-MD5 of each uploaded part is computed the same way. At most
two jobs run at once, each through two reused 1 MiB buffers. A waiting job holds
file names, not file contents, and a cancelled job stops at its next chunk.
Every integrity check runs as before, with the same failures; archive contents
and saved snapshot formats are unchanged. Reproduce the effect on the server's
thread with:

```sh
pnpm --filter @paperclipai/server exec tsx scripts/benchmark-workspace-snapshot-crypto.ts --mib=1024
```

The benchmark saves and restores one synthetic archive through the real storage
functions and the real S3 client. The object store is a local process that
checks each part's Content-MD5. A third process requests a trivial route from
the measured server and times each reply with its own clock. It reports
main-thread busy time, the longest event-loop delay, process CPU time, wall
time, peak memory, and the latency of the unrelated requests. To compare two
revisions, run it from a checkout of each. The result is synthetic: the store
is on loopback without TLS, and sandbox transfer is excluded.

Archive transfers that still stream on the server's thread use bounded 1 MiB
filesystem stream buffers to reduce event-loop handoffs under background load.
Reproduce that scheduling effect with:

```sh
node --expose-gc scripts/benchmark-workspace-archive-io.mjs
```

This bounded benchmark alternates three baseline/treatment pairs over the same
32 MiB archive with 5 ms of competing main-thread work per turn. It runs real
hashing and encryption file passes, compares plaintext and ciphertext digests,
and reports callback counts and diagnostic peak memory growth. Larger buffers
trade additional bounded stream memory for fewer scheduling handoffs. The result
is synthetic; it does not identify the competing workload or establish hosted
finalization latency, and excludes sandbox, database, and object-storage time.

Preparation creates a saved baseline, and native finalization saves the stopped
writer's files before releasing its persistence obligation. Replacing a
webserver reconnects to the recorded allocation without copying files back to
a controller checkout. Saved versions restore in a new sandbox without the old
host, sandbox, or Git remote. Files changed since the last save still depend on
the live sandbox: losing that allocation can lose those edits. There is no
periodic workspace backup in this release.

Remote workspace command timeouts report `remote_workspace_operation_timed_out`
with the operation (`prepare`, `repository`, `archive_helper`, `capture`, `restore`,
or `cleanup`) and its timeout in milliseconds. Command output is excluded from
that diagnostic. A timeout does not prove the remote process stopped or that a
save failed before publication. Reconcile the existing workspace and operation
receipts before recovery; the transport does not automatically repeat the command.
The internal helper commands suppress Node runtime warnings so their fixed
failure labels stay separate from warning text. Actual command errors still
fail the operation. This does not change an agent process's environment.

Most remote workspace commands have a fixed 300-second budget. The `capture`
command, and the extraction step of `restore`, read, hash and verify the whole
tree, including every Git repository's object store, so their budget follows the
tree's size like the archive transfer's: 60 seconds plus 1 second per MiB, never
below 300 seconds, up to a ceiling. Restore uses the archive's expanded size. Capture uses
an estimate that it takes while it installs the archive helper: the sizes of the
files the archive will read, without reading them. Like the archive, the estimate
skips dependency trees that Git does not track. If an entry cannot be read, or
the estimate takes over 20 seconds, the size is unknown and the capture takes the
ceiling. The estimate is a guide, not a guarantee: a tree of very many small
files can need more than its sized budget. Each Git command inside the archive
gets what remains of that budget.

`PAPERCLIP_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS` sets the ceiling (default
`1800000`, range `300000`–`86400000`). A workspace that needs more than its
budget still fails with `remote_workspace_operation_timed_out`. If the sandbox
provider cannot confirm the command's result, the failure is the provider's
unconfirmed-result error instead. Re-creatable data, such as a full clone of a
large Git repository, keeps saves fast when it lives outside the workspace.

A save of an unchanged tree does not read the files again. After a full capture
during which the tree did not change, the sandbox keeps the capture's receipt,
its manifest and a fingerprint of the tree's metadata in
`.paperclip-runtime/workspace-capture-cache`. The fingerprint records every
entry's path, mode, size, modification and change times, device, inode, link
count and link target, Git internals included. It is kept only if no entry
changed in the 2 seconds before the capture. The next save fingerprints the tree
again. On an exact match it offers the kept receipt, and the server accepts it
only when it names the committed parent snapshot exactly: same manifest digest,
archive hash and size. That save then reuses the parent snapshot without a
capture, transfer or upload. Any other case runs the full capture. That
includes a new sandbox restored from a snapshot, and a tree whose Git storage
the fingerprint cannot cover: a linked worktree, a common directory or alternate
objects outside the workspace, or a link inside Git storage.

A full capture checks every Git repository in its private copy before it reports
success: `git fsck --connectivity-only` for the history, `git index-pack
--verify` for each pack, and a hash of each loose object. The checks run one
after the other beside the writing of the archive, which is removed if one of them
fails. What passed is named by a digest of its content, and the server keeps those digests as
`metadata.gitCheck` of the snapshot, in the transaction that commits it. The next
capture gets the record of its parent snapshot as an argument:

- A repository with the same content in every file of `.git` skips the history
  and pack checks. Only the file times, file numbers, owners and sizes in the
  index don't count, because `git status` rewrites them after a restore.
- In any other repository the history check runs in full, and so does the check
  of each pack that the record doesn't name.
- The loose objects of a repository that changed are all hashed.
- A record holds only for the bytes that are in the archive. Git and the archive read the copy at different times, so the
  copy is hashed before and after the checks, and the archive's own list must name the same content. Otherwise the capture
  is refused as changed (`check=git_copy`), like a workspace that changed while it was read.
- What only looks like a change refuses nothing: an index that says the same with new file times (any `git status` by
  another program writes one), and an object file with a new time or file number that still holds the bytes that were
  copied. A restored sandbox gives its files new numbers when its real disk takes over.
- If anything wrote to the copy during the checks, even the same bytes, the save goes on without a record of that
  repository, and the next one checks it again. Git itself does that to a repository with a sparse index, because it
  makes the lists of the folders that the index leaves out. So such a copy is checked before it is listed and archived.

The check's version, Git's version and the object format are part of each digest.
A record that is missing, cut to its limit of 150 digests, or made for anything
else therefore costs the whole check and never skips one. Nothing is read from
the sandbox to decide this. An import that reads its source only once leaves no
record. An unchanged folder that was checked in full gives its record to the
parent snapshot. `saveTiming.gitCheckRuns` on the save's operation counts the
repositories, and the histories and packs that had to be checked.

Loading an encrypted saved snapshot cancels its storage request after five
minutes without incoming bytes, including a wait for response headers. Incoming
bytes renew that idle deadline, so a large download can take longer while it
makes progress. The failure is `remote_workspace_snapshot_download_stalled`;
private download scratch is removed before returning and the saved snapshot is
unchanged. Preparation offers its existing bounded retry only after rechecking
the same clean saved version and workspace owner. Caller cancellation still
cancels the request and does not become a download timeout.
Export cleanup keeps this typed timeout diagnostic in the operation's
`metadata.exportCleanup.lastError`. Other cleanup errors retain a generic message.
The saved snapshot stays acknowledged and the cleanup obligation stays pending
until the existing reconciliation path settles it.

Files reads use the current committed saved version when remote authority is
clean and has no active writer, even while its old allocation remains recorded.
The saved loader verifies the company, workspace, snapshot, and archive before
reading. Dirty or writer-owned authority uses the live allocation and cannot
substitute an older save if that allocation is unavailable. A saved read permits
cleanup to clear its recorded allocation while the epoch, snapshot, source,
clean state, and absent writer stay identical. A new or reintroduced allocation
still invalidates that read. Live reads retain the full allocation fence, and
private saved-file copies are removed after use.
Embedders that omit the optional saved-file loader keep valid live reads. They
still report unavailability when neither a live location nor a loader exists.

Existing local task workspaces require an explicit import. Run from a source
checkout with the deployment's database, S3, and key configuration loaded:

```sh
pnpm --filter @paperclipai/server exec tsx scripts/migrate-remote-workspaces.ts \
  --company-id <company-uuid> --workspace-id <workspace-uuid> --dry-run
pnpm --filter @paperclipai/server exec tsx scripts/migrate-remote-workspaces.ts \
  --company-id <company-uuid> --workspace-id <workspace-uuid> --apply
```

Dry-run is the default and reports eligibility and blocking reasons without
importing. Apply retains the source folder, uploads an encrypted snapshot,
independently restores it for verification, rechecks source/writer state, and
atomically activates remote authority. Active execution, unresolved operations
or recovery, unsafe paths, and explicitly concurrent shared writers block
import. An interrupted apply retains its journal and admission hold; retry the
same command to reconcile it before starting another writer.

An import preserves the workspace's lifecycle state and the task's current
workspace binding. It can import an archived or superseded workspace without
reopening the task or selecting that older workspace for future turns. A changed
task binding during the import blocks publication.

If an archived folder has already been removed, the importer can reconstruct it
in private scratch space from its encrypted task-directory restore point or
validated Git restoration recipe. For older Git workspaces without a recipe,
it requires a successful branch-deletion receipt and the exact saved commit in
the verified source repository. It never substitutes today's default branch.
Git restore points retain unpushed history and staged and unstaged edits, even
when the source repository has pruned the saved branch. Missing, expired,
corrupt, or unbound sources block the import. Publication still requires an
independent download and restore of the new encrypted snapshot. The old folder
remains absent, and the importer does not change the original restore point.

An interrupted archived Git import reuses its original uploaded archive after
authentication, including when the upload reply was lost. It does not rebuild
that archive from today's remote branch pointers. The original import journal,
restoration recipe, task binding, and execution fences must still match before
publication. Saved nested sources must still belong to the same company and
project with the same repository URL; publication locks and rechecks those source
rows. Imports from mutable local folders still recapture and compare the
current files; a saved upload does not permit later local edits to be discarded.

If every recorded snapshot upload is definitively absent, an unpublished
archived Git import can recapture the same validated logical source. Private Git
administrative bytes can differ between reconstructions. The original journal
and every upload attempt remain recorded; available prior uploads and concurrent
publication winners are reused. Unknown or corrupt objects block recapture.
The source recipe and ownership checks still gate authority publication.

When the verified Git source still exists, reconstruction also copies its local
`info/exclude` rules into the private repository before applying a saved restore
point. This keeps saved ignored files, including recovery receipts and bundles,
in their original classification. The source ignore file stays unchanged.
Symlinked, oversized, or changing source ignore files block reconstruction.

Archived imports restore nested linked checkouts as private standalone
repositories. The saved branch name belongs to the old path, so reconstruction
does not register a new worktree or reset a branch in the shared project cache.
A verified cache can supply Git objects without copying its current working
files. Each private copy retains the restore point's extra commits under local
refs so they survive portable archive capture and garbage collection. Ordinary
linked-worktree recovery still requires its original path ownership.

Shared physical folders require Cloud's offline enrollment maintenance process.
A task-level hold cannot fence another workspace record pointing at the same
folder. Maintenance verifies that legacy deployments have stopped and that no
runs are active or queued, then imports nested task directories before parent
roots. A parent can omit a runtime-created nested task folder only after an
independent restore and source comparison prove that its committed snapshot
covers those bytes. The parent snapshot records that dependency, and retention
pins the child snapshot until the parent is deleted. Changed or unavailable
nested data blocks publication. Ordinary user folders remain in the archive.
Interrupted maintenance resumes the same import journals; completed records
leave the pending set. Original folders remain on the retained volume.

Supported sources include empty task folders, repository URLs, and managed
mutable repositories. Authorized mentioned projects attach all their configured
Git repositories as writable copies under `.paperclip-repositories/` in the task
workspace. These copies use the existing remote save/restore lifecycle and do not
write to the source project's folder. Later turns retain their saved paths, refs,
pins and edits, and recheck each retained project's access and trust policy.
New repository attachments after a save are acquired separately from the saved
archive. Repository refs use `repoRef`, then `defaultRef`, then the Git remote's
default. A configured remote branch is resolved before its checkout is published.
Configured local folders use the legacy path until imported. V1 rejects explicitly read-only sources
and custom cleanup/teardown commands on remote close. Automatic Core services, manual workspace jobs, services,
and runtime commands are also rejected before any local directory access; run
those commands through an agent task. One writer owns each logical
workspace; separate workspaces can run concurrently. The Files panel identifies
**Live workspace** and **Saved copy** with its save time. An unavailable dirty
allocation is not silently replaced with an older saved copy.

Workspace validation failures show their redacted explanation in the task's
failure notice. They retain the normal Retry permission and admission gates.
Retained-folder access and trust denials use this explanation; low-trust project
boundary denials retain their dedicated project-access action.

Remote archive capture retains fixed validation failures and a closed set of
Node filesystem codes as `remote_workspace_archive_fs_<errno>`. The transport
accepts exact diagnostic messages from separate or combined command output.
Paths, filenames, file contents, and unknown errors remain redacted. The existing
full-disk and unfinished-Git messages keep their priority. These diagnostics
describe a failed capture attempt; saving and recovery still require their
ordinary verified receipts.

A child or follow-up task can use a remote workspace inherited through its
persisted task binding, including an isolated workspace or operator branch.
Reservation checks current task/run access and all retained workspace sources.
The original `sourceIssueId` remains provenance; it does not prevent authorized
bound tasks from continuing saved work. Explicitly selected roots follow the
same binding contract and the [filesystem access boundary](workspace-repositories.md#filesystem-access-boundary-2026-10-20). Task-assignment
grants are not filesystem permissions. The single-writer fence still applies.
If reservation finds a current running writer, the bound task uses the existing
workspace wait and scheduled retry path, including for isolated workspaces and
operator branches. Reservation does not acquire another allocation or change
the writer's saved files. A stale writer or a stopped writer with unfinished
saves still requires reconciliation; contention retries cannot clear that fence.
The wait retains the run's admitted assignment role so reassignment during
preparation cannot resume the former assignee through the guest-run path.

Use the focused `remote-workspace-*` and `remote-workspaces.integration` suites
for storage, import, retention, and lifecycle regression checks. These checks do
not qualify a deployed Runner/provider or a zero-outage webserver deploy. Keep
the existing persistent volume until the other instance data paths and deploy
handoff are separately qualified. See the
[snapshot storage contract](#experimental-remote-workspace-snapshots).

## S3-backed run evidence

New logs and opted-in provider traces automatically use the instance's existing
S3 storage configuration, bucket, credentials and prefix, under `run-logs/` and
`provider-traces/`. No extra storage switches are needed. Local-disk instances
remain local. See [run evidence storage](run-evidence-storage.md) for required provider
capabilities, stable keys, operating limits, automatic history migration and qualification.
Do not remove a web volume until its complete retained evidence inventory and
the independent disposable-server requirements are satisfied.

## Volume-free execution admission

With `PAPERCLIP_EPHEMERAL_SERVER=true`, workspace preparation requires Paperclip
Runner and remote workspace storage. A fresh run still has its initial `legacy`
label at this phase; that label is not the selected execution mode. The runtime
selector checks the resolved native warm lifecycle before admission and rejects
legacy or per-turn execution. External conversation providers keep their existing
exemption because they own no task filesystem. Source resolution checks this
contract again before a configured host folder can fall back to local storage.
When the task source's project uses plugin storage that the selected
environment cannot serve, the refusal names that storage and environment and
ends the run `configuration_incomplete` (reason
`project_storage_environment_incompatible`). See
[project-environment-compatibility.md](project-environment-compatibility.md).

A workspace already saved in remote storage stays there. Only a Paperclip
Runner agent in a sandbox environment, or a supported agent in an SSH
environment, can restore and save it. When the task's agent now runs in another
environment (for example, it moved to a plugin computer), preparation refuses
the run before any workspace or environment work and ends it
`configuration_incomplete` (reason `remote_workspace_environment_incompatible`).
The saved workspace and the task's binding to it are unchanged. The task
notice asks the owner to assign the task to an agent that can use the saved
workspace, or to change the agent's environment. Run-failure reporting skips
this pre-dispatch outcome.

A replacement controller reconstructs an active remote agent-directory cache
from the registered sandbox, including unsaved files. The remote directory,
lease and save baseline remain unchanged; current canonical files are never
uploaded over the retained execution. Remote collection and cleanup serialize
through Postgres across controller homes. A missing remote collector retains a
pending save instead of treating an empty local cache as the agent's files.
A run whose instruction preparation finds another operation on the same
agent's directory holding that lock does not fail. Before native admission it
is cancelled as an expected wait and a `agent_directory_busy` retry is
scheduled 5 to 15 seconds later; this lane spends no failure retries and stops
after 30 attempts. A native run resuming on its own saved state instead stays
on the same run and is rescheduled through the same-run retry schedule; its
count is kept on the run's context so a resume claim does not reset it, and a
Stop, a lost lease or a moved task leave it to normal settlement. A busy lock
met while collecting files after a turn is not deferred this way.

Agent configuration writes refuse external instructions on a volume-free
server. An agent's managed instruction paths are saved as absolute paths under
the home of the server that wrote them, and each replacement server can have a
new home. When a configuration change keeps the saved `instructionsFilePath`
of a managed bundle, the bundle stays managed and its paths are rewritten under
the current server's managed root. A change that sets a different
`instructionsFilePath` is classified from that path and is still refused when
it points outside the managed root.

### Runner controller state on a restarted volume-free server

A volume-free server keeps Runner controller files under
`runtime/paperclip-runner/durable-sessions/` while it runs. Its durable record is
the Postgres checkpoint, so those files are disposable. Early in startup, before
any controller can write, a volume-free server claims an empty (or absent) state
directory by writing `.volume-free-owner.json` there. A later start that finds
this marker treats every file in the directory as its own, and the data
eligibility gate does not count it as legacy volume data; normal restart
recovery reconciles it as it would after a crash of a volume-backed server. A
server started without `PAPERCLIP_EPHEMERAL_SERVER` removes the marker, because
from then on it may write files that exist only on that disk.

A volume-free server that finds files it did not claim (a mounted legacy volume,
or a directory written before this marker existed) logs a warning and keeps the
existing protection: if the native controller check finds state the database does
not prove, startup refuses and the error names the run, the task and the file,
because that file may be the only copy of the run's progress. Adopt it with the
native controller migration first.

## Experimental remote workspace snapshots

Migration [0421_bright_skaar.sql](../packages/db/src/migrations/0421_bright_skaar.sql)
adds the company-scoped `execution_workspace_snapshots` ledger. It records the
workspace, source operation/run, parent, generation, writer epoch, encrypted
object receipt, hashes, manifest digest, and retention state. Integrity and key
fields remain nullable while an upload is pending. Upload attempts record their
candidate object keys before I/O so a lost reply can be reconciled and abandoned
objects can be reclaimed. Object existence alone is not a committed save.

`execution_workspaces.metadata.remoteWorkspace`, schema
`paperclip.remote-workspace.v1`, holds the source, epoch, committed snapshot ID,
remote allocation/path, writer run, and dirty flag. Paths in this record belong
to the remote allocation. Save publication checks the current writer/epoch and
atomically commits the ledger row, authority pointer, and operation receipt.
`execution_workspaces.metadata.remoteWorkspaceSnapshotRepositories` records the
committed snapshot ID and the repository descriptors covered by that archive.
Reservation retains this coverage when it adds requested repositories to the
current source. Successful save publication advances coverage and the snapshot
pointer together. Older saved workspaces capture their previous source inventory
at the next reservation. Newly attached repositories use normal acquisition;
they cannot claim coverage from an older archive. No schema migration is needed.
`workspace_operations` journals preparation, save, restore, and local import;
large file bodies stay outside the database. Ledger identities deliberately
survive source-record deletion so object cleanup can finish.

Snapshots stream through authenticated encryption into S3. Portable archives
preserve supported files, modes, empty directories, confined symlinks, and Git
checkout/index/object state, including unpushed history. Linked worktrees and
object alternates are normalized into standalone Git storage. The versioned
exclusion policy omits runtime transport material and proven rebuildable
dependencies; unsupported entries fail the save.

A whole save has one of two archive formats. `execution_workspace_snapshots.format`
names the one a save has. In `paperclip.remote-workspace-archive.v1` every file is stored
as it is. In `paperclip.remote-workspace-archive.v2` each ordinary file is
compressed on its own. Git packs, loose objects, and files whose first MiB does
not shrink stay as they are. A larger file that shrinks only at its start can
take about 0.03% more than its own size. `server/src/services/remote-workspace-archive-io.ts` describes
the layout. Both formats hold the same list with the same `manifest_digest`: it
covers each path, type, mode, link, and the size and hash of the expanded file.

`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION` controls the saves made at the end of a run.
Set it in the server environment on every controller (or combined server) and
restart. Unset or `off` keeps the first format. Only `on` enables compression;
any other value stops startup.

**Before enabling writes:**

- Deploy the reader to every server, controller and cleanup worker first.
  **From the first compressed save onward, no build without the reader may
  serve.** It would refuse the save with `remote_workspace_archive_invalid_header`.
  Turning compression off changes future writes, not the saves already stored.
- Keep `PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=off` on every controller
  serving a store where compressed saves are written. The servers' cleanup of
  replaced saves can read a damaged compressed replacement again at every startup.

With `on`, only the save at the ordinary end of a run can use the second format,
and only if the server recorded that a turn of that run began (a `turn.accepted`
or `turn.started` event). This holds in a sandbox and in an SSH environment, and
also when the server takes up the end of a finished run again after a restart.
Local adapters that run over SSH record no such event, so their saves stay in
the first format.

The machine that holds the workspace counts **the header, manifest and
uncompressed file contents**, just as the upload does. It compresses from 64 MiB
through 32 GiB inclusive. Smaller folders save too little transfer time, and
larger ones would exceed the compressed upload limit. Both use the first format.

Every other save uses the first format:

- saves before a first turn: initial, repository and checkout saves;
- the save of a run that ended without a turn;
- a recovery's save of a run that broke off, also after a turn, and the save
  after a stopped SSH writer;
- seeds, imports and the server's fallback copy when the sandbox disk is full.

A new Runner task on a project's checkout in a sandbox can begin its first turn
before anything is saved, and its first save can then be the one at the end of
that run: with `on`, that save is compressed like any other run's, with no save
in the first format behind it.

A retry, a recovery's too, reuses an archive that an earlier try of the same save
already captured, in its original format. An unchanged workspace may be saved
once more when the format changes.

Before writing anything, a restore expands each compressed file up to its
listed size and checks its size and its hash. It expands the files again as it writes them.
A compressed file that fails these checks gives
`remote_workspace_archive_file_size_exceeded` or
`remote_workspace_archive_file_hash_mismatch`; Files answers `file_changed`. An
archive of an unknown format is `remote_workspace_archive_invalid_header`. The
limits of Files and the time budget of a restore count the expanded size.

Two limits bound what a compressed archive can put on the server's disk:

- **At the upload.** The server stores no compressed archive whose expanded
  size, the size the same save has in the first format, is above 32 GiB. It
  refuses the save before anything is encrypted or sent
  (`remote_workspace_snapshot_expanded_too_large`), and the workspace's last save
  stays. The upload reads the total that the archive records; a restore checks
  that total against the list. The first format has no such limit, and the
  machine that holds the workspace counts the same size before it chooses the format.
- **At a restore.** On the server's own disk, restore checks free space once
  before expanding a compressed archive. If the listed file sizes would leave
  less than 5% of the disk's whole size free, or less than 256 MiB if that is
  more, it refuses the restore (`remote_workspace_archive_no_room_to_expand`).
  So a disk with less than that free restores no compressed save. Files then
  still lists folders and opens files, which reads only parts of the archive, and
  answers `changed_unavailable` for its list of changed files. The check does not
  reserve space: other writers, directories and block rounding can use that
  margin. A restore in a sandbox does not check.

A save can also need another one, its base (`paperclip.remote-workspace-archive.v3`).
A server writes such saves only where [a setting](#saves-that-keep-only-what-has-changed)
asks for them. A build without this reader refuses such a save with
`remote_workspace_archive_invalid_header`.

Such a save has the full list of the folder, so the list's digest is the one that a
whole save of the same folder has. A file that the base has with the same bytes at
the same path is only marked, as long as it has not changed since the base. A file
that was changed or removed once is carried again, also when it has the same bytes
as in the base. Everything else is in the save itself. The base is a whole save (v1
or v2) of the same workspace. `base_snapshot_id` names it while the save is pending,
and never another one after that. The database refuses a base from another
workspace, a base that needs a base itself, and the deletion of a base that a save
which isn't deleted still names.

- **When it is read,** the server gets both, from the store or from its own checked
  copies. It puts them together in private scratch as one full archive, checks every
  file against the list, and hands that to the ordinary restore. Putting them together
  may take at most 15 minutes, not counting the time to get them. Before it writes,
  the server checks the free space once, with the same margin as a restore. That
  reserves nothing. No Git runs on the server for this.
- **Before the restored folder is put in place,** the sandbox counts the Git objects
  of each repository again, unreachable ones included. The save recorded the number
  and one digest of all names.
- **When its files are recovered into another workspace,** the server checks each
  file against the list, as for every save. It does not count the Git objects there,
  so a repository among those files can lack one that nothing refers to.
- **Files** reads one file from the save or the base, and only one that the chosen
  save's own list names. If the base is lost, the save's own files can still be
  opened. The Changed view needs the complete folder. It reports
  `workspace_unavailable` if either part cannot be verified. Its scratch limit
  counts the larger of rebuilding the archive and extracting it, not both at
  once. The stored sizes include the notes, even for a very small folder.
- **When it is received,** its row must name the base already. So the server refuses
  such an archive from a sandbox that sends it by itself, before it stores anything. A
  sandbox can only spoil its own save that way.
  For a row that names its base, the server checks that each file is in the save,
  whole, or is in the base's list and was still taken from the base by the save
  before it.

`remote_workspace_snapshot_base_invalid` says that the base is missing, damaged, or
its key doesn't open. `remote_workspace_snapshot_delta_invalid` says that the save
itself is missing, damaged or doesn't match. A start that ends with either name is
not retried, and never starts the task in an empty folder. A storage outage and a
full disk keep their own names. When the newest whole save is missing from the store,
the task can go on from an older save that needs a base, if both parts are sound.

**A run's next try takes up its own unfinished save again,** in the same row. An upload
that is complete and on record is published, if the store still has the base. Otherwise
the folder is captured again, or the capture that is still in the sandbox is used. If the
setting is off by then, or the base is gone, the row lets its base go and the save is a
whole one. An earlier upload that needs the base stays listed for the cleanup, and is
never published after that, also when it ends later. What remains:

- If the sandbox is gone before the upload was complete, that run can't be saved.
- A recovery that captures the folder of a run anew saves it whole in a row of its own,
  because the folder can be another one by then. The run's earlier upload and the base are
  kept for a limited time ([below](#an-unfinished-upload-that-needs-a-base)).
- A server that stops in the middle of a multipart upload can leave parts in the
  store. They are no readable copy. They are aborted when the row ends, as for every
  save, or when the bucket itself expires incomplete uploads.
- A stopped SSH writer still saves once for each boundary, so its unfinished save
  stays the reason to refuse another.

#### Saves that keep only what has changed

`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA` is `off` (the default), `on` or `beside`. Any
other value stops the start of the server. Only the server's own environment sets it:

| Setting, each begins with `PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA` | Meaning |
|---|---|
| `_COMPANIES` | comma-separated company UUIDs. A company that isn't listed has the setting off |
| `_REPOSITORIES` | comma-separated `owner/name`, or `*`. Every repository of the folder has to be listed. An empty list means no folder |
| `_MAX_SAVES` | so many deltas on one base, 1 to 100, default 10 |
| `_MAX_HOURS` | how old a base may be, 1 to 47, default 24. A replaced whole save can be cleared from the store 48 hours after it was replaced, so a base is never that old |
| `_COMPARE` | `on` (the default) or `off`: whether a server with `beside` compares the pairs it makes |
| `_COMPARE_MB_PER_SECOND` | so many megabytes a second the comparisons of a server may write to its disk on average, 1 to 1000, default 10 |

Turn it on only when every server, controller and cleanup worker runs a build that reads
such saves. After the first one, don't go back to a build that doesn't.

**A save is a delta only if all of this holds,** and whole otherwise:

- The base is the workspace's newest whole save. It is committed, is within the two
  limits above, has more than 1 MB of files, and has the folder's size on its row. So it
  was made after the setting was turned on for the folder.
- The store has the base now, at its recorded length and not written again since. If it
  doesn't answer within 15 seconds, the save is whole.
- The delta before this one was under a quarter of the base.
- The sandbox still holds the list of exactly that base, in
  `.paperclip-runtime/workspace-save-base/list.json`. A new sandbox has none.
- The folder has more than 1 MB, and at most 32 GiB.
- This server does not delete old saves of the company itself
  (`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=on`). Its cleanup can't end a delta
  yet. If both are set, the server says so once at its start.
- The save comes from a sandbox, not from a machine over SSH, and not from a recovery that
  captures the folder anew.

**How it is made.** The base is chosen and named in the transaction that reserves the
save. The sandbox captures the whole folder as always. Then a second process in the
sandbox makes the delta out of that finished archive. It doesn't read the folder again. With
the count of Git's objects it has 30 seconds. The server fetches only the delta and checks it against the base's list.

**When something about the base fails,** the same save starts over whole, once, from the
whole archive that is still in the sandbox. A base that the store no longer has, also
after a second question, goes on record as `workspace.snapshot_missing` in the company's
activity log, and as an error in the server log. That also happens when nothing in the
folder has changed. After such a start over, the next save is whole once more, because the
sandbox still holds the list of the old base.

**A base that was written again.** `metadata.storeMark` of a save is what the store called its
object when it was written (the ETag). The question about the length brings the present name
along, so the comparison costs no further request. Another name means that the bytes were
written again since. Then the server reads the base once: if they are the same, as after a move
to another store, the row gets the new name and the base stays in use. If they aren't, the base
counts as lost, although its length is right. A save without a mark, written before this, goes
by the length alone.

**The delta that the folder stands on** is asked for in the same way, at its length and by its
name. If the store has lost or damaged it, that goes on record too, and the save is whole even
if its base is good: the sandbox still has every file.

**Damage inside the store,** with the same length and the same name, goes past this. A save
only notices it in the base's list of files, which each delta is checked against. In a file's
bytes, the first to read all of the base notices it: a start in a new sandbox, or somebody who
opens the task's files. That start stops with `remote_workspace_snapshot_base_invalid` and
never begins without the files. While the task goes on in its old sandbox, nobody notices. The
next whole save ends it, because nothing newer needs the damaged base then. It comes after
`_MAX_SAVES` deltas, or with the first save after `_MAX_HOURS`.

**Nothing has changed** goes by the list's digest when the last save is a delta. The list holds
every file's hash. Either way the store has to have the last save and the base it needs, by the
names it gave them. If it has lost one of them, the save is whole, also when the run ended
before its turn. With the setting off or on `beside`, only the last save's length is asked, as before.

**`metadata.folder` of a save has the folder's real size,** `bytes` and `files`, for every
save of a folder that the setting covers, whole ones too. If a folder has lost more than
half of either since the save before, that save and its base get no end date
(`metadata.keptBeforeShrink`), and the cleanup leaves them alone. That holds with `beside`
too, and where this server's own cleanup is on: more is kept than before, never less.

**After a lost base** a start is refused by name and the loss goes on record. A sandbox that
still has the task's folder is then the only place with all its files, so the server
stops it and doesn't remove it. No start uses it by itself.
The task says that a part of its saved files is missing, and that no try helps before that
part is back. It doesn't ask for a Retry. Once the base is back, a message or a Retry goes on
in the same folder.

The first to hear of it is the agent who gave the task away: the server starts him once on the
task that he did it from. A person gets a card when there is no such agent, when he can't be
reached, when the hold is still there after a day, or when the task has stopped for another
reason since. The hold ends by itself once the task has gone on.

**`beside` is for a trial.** Every save is whole, written as without the setting, and
counts. The delta of the same moment is laid beside it. Nothing about it can fail the
save, and it holds the end of a turn for **ten seconds at most, in all**: the question about
the base, the sandbox's work on the delta, its way to the store, and the wait for the save's
row if somebody else holds that or the table. Then it is given up, and no later answer can lay
it: a write that comes too late is rolled back. Only the database's own last step, the commit,
can still end after the turn has gone on. It
has no row. `metadata.beside` on the whole save's row says where it is, on which base, both
sums, and how long it held the turn (`heldMs`). Nothing keeps the base of such a delta.

**The bucket has to expire `<company>/workspace-snapshots-beside/` by itself.** Set that before
you turn `beside` on. No code that opens a save accepts these objects, and no cleanup looks at
them. One can also stay there without a pair: when the store took it but didn't say so in time,
or when the server ended just then. In the first case `metadata.besideResult.objectKey` names it.

**What is given up** stops as far as it can be stopped. A question to the store, an upload and
the server's own work end at once. A sandbox provider can't be told to stop a transfer: the
server removes its part of the file at once, and once more when the provider is through.

**A trial that leaves no delta says so on the whole save's row,** in `metadata.besideResult`:
the result, its reason, the base and `heldMs`. The row has an entry from the moment the save
counts, so a server that ends in the middle can't lose one. The turn doesn't wait for the last
word beyond the ten seconds: if somebody else holds the row, or the database is away, the server
tries again for an hour.

**A `different` also gets an entry of its own in the company's activity log,**
`workspace.snapshot_trial_different`, with the save's number and the reason. Nobody who holds the
save's row can keep that from being written. So the difference counts even if the server ends
before the row has it. Where the rules above ask for a
whole save, or the sandbox has no list of the base, there is no trial and no entry.

| `result` | meaning | `reason` |
|---|---|---|
| `different` | the delta didn't fit the whole save, or a part was damaged; also an error in the server log | `delta`, `base`, `transfer` |
| `given_up` | it couldn't be done, and says nothing about the two | `too_slow`, `base_gone`, `base_unanswered`, `sandbox`, `server_ended`, `failed` |

**The server that made a pair compares it by itself,** once both are in the store. A process
of its own reads the whole save, the delta and the base back from the store, not from the
server's own copies. It puts the delta together with its base without writing the result, and
checks the list and every file's bytes on both sides. Then it makes the last check of a
start: each repository has the Git objects that the sandbox counted. It changes neither save.

- One pair at a time on each server. No save, no end of a turn and no cleanup waits for it.
- **It writes about four times the folder to the server's disk:** the base and the whole save,
  each encrypted and decrypted, and the folder's Git objects once more. A folder of 304 MB wrote
  1,220 MB without them. So after each pair the next one waits until `_COMPARE_MB_PER_SECOND`
  covers all that the process wrote (`written`, in bytes), and as much as it could have written
  if it broke off. With the default, a folder of 1.3 GB is compared every nine to eleven minutes,
  and a small one at once.
- At most five pairs wait. Of one more, any of the six is left out, by lot.
- It needs room in the server's temporary folder for the three objects and the larger one
  of the whole save and the base once more, and leaves 5% of the disk free, 256 MiB at least.
  When those are read, the Git objects of the folder take the place of the larger one.
- It ends with its server, and after an hour at the latest. A pair that was waiting or being
  compared when the server ended has no result, and nobody takes it up again.
- Before it looks at a pair, the server says so on the row (`metadata.beside.comparing`). If it
  can't, it doesn't compare the pair now, and tries again ten seconds later. So a pair whose
  result got lost with its server is `unfinished`, and only one that nobody looked at is `not yet`.
- A result that can't be written to the row is tried again for an hour. The next pair doesn't
  wait for that. A `different` also goes into the activity log and the server log at once.
- **What was found stays.** If the two don't fit together, it's `different`, even if the store
  loses a part right afterwards. Only a part that is gone before it was read is `not_compared`.

The result is `metadata.beside.compared` on the whole save's row, with the time, the
seconds, the bytes written, the number of entries in the list and the three sizes:

| `result` | meaning | `reason` |
|---|---|---|
| `equal` | the same folder, file by file | |
| `different` | not the same, also as an error in the server log | `sum`, or the damaged part: `delta`, `base`, `whole`, `git` |
| `not_compared` | it says nothing about the pair and never counts as equal | `base_gone`, `delta_gone`, `whole_gone`, `no_room`, `process_ended`, `process_not_started`, `failed` |
| `left_out` | by lot, because too many waited | |

One question counts them all, the trials without a delta too. A difference in the activity log
counts for its save, whatever the row says:

```sql
with found as (select details->>'snapshotId' as save, min(details->>'reason') as reason from activity_log
  where company_id = '<company-uuid>' and action = 'workspace.snapshot_trial_different' group by 1)
select case when found.save is not null then 'different'
    else coalesce(metadata->'besideResult'->>'result', metadata->'beside'->'compared'->>'result',
      case when metadata->'beside' ? 'comparing' then 'unfinished' else 'not yet' end) end as result,
  coalesce(found.reason, metadata->'besideResult'->>'reason', metadata->'beside'->'compared'->>'reason') as reason,
  count(*), min(created_at), max(created_at)
from execution_workspace_snapshots left join found on found.save = id::text
where company_id = '<company-uuid>' and metadata ?| array['beside', 'besideResult']
group by 1, 2 order by 1, 2;
```

**What it says about turning `on` on:**

- **Any `different` speaks against it,** wherever it was found.
- **`unfinished` and `server_ended` are open, and an open one stops the decision.** The server
  ended while it was at work on that save, and it may have found a difference that it could no
  longer write anywhere but in its own log. Look for the save's number in that log: a line with
  `different` counts as one. If the log of that time is gone, count the save as different. An
  `unfinished` that is younger than two hours can still be at work.
- **`not yet` for a pair older than a few hours** means that its server ended before anybody
  looked at it. That says nothing about the two.

The numbers of the open ones:

```sql
select id, created_at from execution_workspace_snapshots
where company_id = '<company-uuid>' and (metadata->'besideResult'->>'reason' = 'server_ended'
    or metadata->'beside' ? 'comparing' and not metadata->'beside' ? 'compared')
  and not exists (select 1 from activity_log where activity_log.company_id = execution_workspace_snapshots.company_id
    and action = 'workspace.snapshot_trial_different' and details->>'snapshotId' = execution_workspace_snapshots.id::text);
```

**The way back:** turn the setting off. The next save of each folder is whole, also when
nothing has changed. The deltas from before still open.

**Turning it off isn't enough for a build that can't read deltas.** A run that is still at work
can finish one that was already in the store, and a quiet folder keeps standing on its last
delta. So start every server anew with the setting off, and go back only when this answers
nothing. A folder in the answer needs one more run on this build:

```sql
select w.id as folder, s.id as save, s.status from execution_workspace_snapshots s
join execution_workspaces w on w.id = s.execution_workspace_id and w.company_id = s.company_id
where s.base_snapshot_id is not null and (w.metadata->'remoteWorkspace'->>'snapshotId' = s.id::text
  or s.status in ('pending', 'uploaded') and exists (select 1 from heartbeat_runs r
    where r.id = s.source_run_id and r.company_id = s.company_id and r.status in ('queued', 'running')));
```

**Before you go back to a build that doesn't know `metadata.keptBeforeShrink`,** also after
`beside` alone: where that build's own cleanup is on, it gives the saves with this mark an end
date and deletes them. Leave the cleanup off there, or leave the company out of it
(`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES`), or run this once after the
last server of this build has stopped, and before the cleanup is on. An older cleanup goes by the
date alone:

```sql
update execution_workspace_snapshots set delete_after = '9999-12-31'
where metadata ? 'keptBeforeShrink' and status = 'superseded';
```

The current snapshot and active run/restore/recovery/unfinished-operation
references pin saved data, including Retry and retained recovery predecessors.
Unreferenced superseded versions receive a seven-day grace.
`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_SUPERSEDED_GRACE_HOURS` sets a shorter one,
in whole hours from 24 to 168, only for a save that a newer save replaces. That
deadline is written when the newer save commits, and an existing deadline is not
rewritten. Versions the cleanup pass schedules itself, and unfinished uploads,
keep seven days. The grace never replaces the checks below. Before cleanup a
published save needs a readable committed descendant in the same workspace
or an explicit owner retirement receipt. Deleting a workspace, losing its
pointer or retiring an unfinished upload is not such a receipt.

**Before a replaced save is deleted, cleanup reads its replacement from the
store and verifies it,** both at claim and again before deletion, with both rows
locked. When both saves are v1 this proves the stored object, not each file.
**If either save is compressed (v2), the replacement must also restore.** Cleanup
uses the normal restore under a long temporary path so extraction has no more
room for file names than at a standard cold start. The scratch folder holds the
decrypted archive and expanded files together. Cleanup removes it on exit from
the check, but a crash can leave it behind.

**A base that a save still names is not up for deletion** (v3). Cleanup asks this
before it looks for a replacement: at the claim, before the deletion and in a dry
run. Cleanup cannot verify a save that needs a base yet. It neither deletes a
published one nor accepts it as a replacement, so that save stays in the store, and
its base with it. That is why a server whose own cleanup is on writes none.
An unfinished one ends as follows.

#### An unfinished upload that needs a base

If its run doesn't come back to such a save, its upload can hold the only copy of a file.
**A newer whole save of the same run does not end it early:** that save may have been made
while the sandbox lacked a file, or the store may have lost it since. So the upload and its
base stay for 90 days from the start of the save. Then cleanup writes a report, and
seven days later it deletes the upload. The report is the activity
`workspace.unfinished_upload_expiring` in the company's activity log, and a warning
with the code `workspace_unfinished_upload_expiring` in the server log. It names the
save, its base, its task, its size, its start and the day it goes. The report and the
seven days are written together. If the report can't be written, nothing is deleted,
and cleanup tries again 15 minutes later.

A save that is still running holds the upload as well, before the report and after it.
So does an open recovery, or a waiting or running Retry, of the same run or of a Retry
that followed it, also when that run's task only works in another task's workspace. The
failed operation of the save holds it only until the report. The base keeps its own
deadline all the time. If that has passed when the upload goes, the base goes with it,
once cleanup has verified a replacement as for every replaced save.

A row without any upload on record has nothing to keep. An upload is on record before
its first byte is sent. Once the run has ended, the reconciler closes such a row and
its base is free, as for every save.

**A server whose cleanup is off (the default) deletes nothing and reports nothing.** It
keeps every such upload and its base. In `dry-run`, the preview lists as `wouldReport`
what would be reported.

**To get the files back,** while the upload is still there:

1. **Ask whoever owns the task first.** The report names the task (`issueId`). Only the
   operator of the server runs the script, and only after the owner's yes: it opens the
   saved files of a task.
2. **Run it from a source checkout** of the server's build, with the deployment's
   database, S3 and key configuration loaded. The folder must be empty or not exist yet:

   ```sh
   pnpm --filter @paperclipai/server exec tsx scripts/recover-unfinished-workspace-save.ts \
     --company-id <company-uuid> --snapshot-id <snapshotId of the report> --folder <empty folder>
   ```

   It reads the database and the store and changes neither. It puts the upload and its
   base together, checks every file against the save's list, and writes the complete
   folder to `<empty folder>/files`. That is the task's folder as it was when the save was
   made. The disk needs room for about three times its size.
3. **Compare it with the task's present folder,** and give the owner what is missing
   there, for example as attachments to the task. The script does not put anything back
   into the task by itself. No save keeps Git's reflogs, so `git stash list` is empty in
   the recovered folder. The newest stash is still there as `refs/stash`, and the older
   ones are commits that `git fsck --unreachable` lists.
4. **Delete the folder** when the owner has the files.

The script opens only an unfinished upload that needs a base, and only if the company
and the save belong together. Otherwise it ends with a name and writes nothing:

| name | meaning |
|---|---|
| `remote_workspace_recovery_save_not_found` | this company has no such save |
| `remote_workspace_recovery_save_deleted` | it is deleted, or its deletion has begun |
| `remote_workspace_recovery_save_not_an_unfinished_upload` | the save was published, or needs no base |
| `remote_workspace_recovery_upload_not_complete` | the upload was cut off before its end |
| `remote_workspace_recovery_folder_not_empty` | the folder holds something |
| `remote_workspace_snapshot_delta_invalid` | the upload is missing or damaged |
| `remote_workspace_snapshot_base_invalid` | its base is missing or damaged |

As for files recovered into another workspace, the Git objects are not counted, so a
repository can lack one that nothing refers to.

The restore runs without a row lock so a new save can publish while it runs.
The locked checks must then find the same replacement and the same bytes. If
a different save has taken its place, cleanup checks that save instead. At
claim and again before deletion, cleanup allows two restores per candidate.
If a third is needed, it keeps the object, records `snapshot_cleanup_failed` and
moves on. As after any other cleanup error, the rest depends on the save:

- **It was due, or cleanup had already claimed it:** cleanup tries again 15
  minutes from the start of the page.
- **It was not due:** its status and its deadline stay as they were. That is a
  committed save without a deadline, or a superseded one whose deadline lies
  ahead. The error sets no timer. A later scan checks the save again. If a
  replacement then passes, a committed save gets a fresh seven-day grace, and a
  superseded one keeps its deadline.

If no replacement passes verification, the older save returns to committed
without a deadline. A worker caches restore results, including refusals, for
15 minutes from the start of the page and expires them at the start of a later
page. Expiry does not wake the worker. A later scan can check the save again
and, if a replacement passes, give the older save a fresh seven-day grace.

Unproven legacy cleanup claims return to committed without a deadline.
Retention uses committed producer notifications and actual deadlines;
pinned history and an empty queue do not cause recurring scans. Deletion fences
new adoption, rechecks references, and removes every recorded upload candidate
and winning object within the company/workspace prefix.

Configure retention at startup on every controller (or the combined server),
not just the API process. `PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION` accepts
`on`, `dry-run` (log due, unpinned candidates without verifying their format
or storage, changing rows or deleting objects), or `off` (default, no retention worker).
`PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION_EXCLUDE_COMPANIES` is a
comma-separated list of company UUIDs to skip, including pending deletion
retries. Omit the variable for no exclusions. Blank or invalid values for
any of these settings stop startup. If a UUID matches no company, the controller
logs `snapshot_retention_unknown_company` with `unknownCompanyCount` and
starts without retention for any company. Check the mode, exclusions and
`matchedCompanyCount` on every controller after restart. An old process
keeps its previous settings until it stops. Exclusion does not restore a
snapshot already claimed for deletion. Cleanup failures log a
`snapshot_cleanup_failed` warning with `count` and `errorCode`.

When retention finds a pinned version, it records the first reference that holds
it in `metadata.retentionPin`: the current pointer, an importing parent, an
operation, an unfinished child, a save that needs it as its base, a run, or a
recovery action. The candidate query
leaves that version out while the recorded reference still holds, so execution
notifications do not re-examine unchanged history. When the recorded reference
releases, the next pass checks every reference again. It records the next
reference that holds, or schedules or retires the version. The record is durable,
so a restarted server keeps the exclusion. A version without a record, such as
one saved before this change, is examined once. Wakes coalesce for up to one
second.

Database backups contain snapshot receipts, not S3 payloads or encryption keys.
Disaster recovery requires the database, object store, and original master key.
Unsaved live sandbox edits remain outside that saved-version guarantee. See
[setup and explicit local import](workspace-storage.md#experimental-native-remote-workspace-storage).

## Git commands of the server

The server starts Git for task repositories only through `withServerGit`
(`packages/adapter-utils/src/server-git.ts`) or `serverGit`
(`server/src/services/server-git.ts`). `server-git-inventory.test.ts` fails when
a new place starts Git in another way.

Without `enableManagedSandboxOnly` the helper passes the arguments and the
environment on unchanged. With it, the helper does three things:

- **Settings.** It gives a fixed value to each repository setting that names a
  program, a proxy, a certificate rule, or another address. It removes settings
  that it does not know from the server's copy, and the run log names them. The
  first version of the file stays in `saved-repository-settings` for 30 days.
  That folder keeps at most 1,000 files and 64 MiB. Over that, the oldest go first.
- **Lock.** Commands share one lock file for each repository, in
  `locks/repositories`. A change of the settings file or a repair uses it alone.
  After 20 seconds the caller gets `workspace_repository_busy`, and the run
  starts again automatically. A full disk or a missing permission gives
  `workspace_repository_not_writable` instead. Use `ifGitFails` for a fallback
  value. It accepts only an answer from Git: Git ran and ended with an exit code,
  or the folder does not exist. A repository in use, a file error, a timeout, a
  stopped Git, or a Git that cannot start is an error. Use `ifGitGivesNoResult`
  only where the value means "not known". A save has no fallback for the history.
- **Company.** The company comes from the folder where the command starts. Each
  repository that the command reaches from there must belong to the same company.
  This also applies to submodules, worktrees, borrowed files, linked folders, and
  files that a setting names. Otherwise the command stops before it changes
  anything. Only a setting that names such a file is left out.
  No link in a Git folder may lead outside the company, also when its target does
  not exist. The server checks all folders, also the object folders, the folders
  that a link leads to, and borrowed object folders. A temporary Git folder that
  uses a repository belongs in `ownerFolderOf`.

When Git cannot use a repository, the caller gets
`workspace_repository_unreadable` with the reason, and the repository stays as it is.

Before a run, `prepareTaskRepository` makes a new Git folder for a repository in
that state (`server-git-replace.ts`). It copies branches, commits, stashes, the
index, worktrees, and the known settings. It follows a link only inside the same
Git folder. It leaves out all other links, unknown settings, and borrowed files
from outside the company. Git then checks the copy. If something is missing, the
server takes it from a new clone of the project. If it cannot read a branch, the
branch starts from the last commit in its history. If something is still missing,
or if a worktree has no `HEAD` that Git can read, the server changes nothing, and
the run log says why. The new folder takes the
place of the old one only after the check. Branches keep their names.

The save of a task goes only into a repository that belongs to this task alone:
`ownTaskRepository`, and no other worktree uses it. A repository that tasks share
gets nothing from a save, because a save also has files that the task did not
commit. The save does not change its branch either.

If the server needs the save of a task and the save is damaged, the run ends with
`git_cache_restoration_failed`, like in a normal restore, and the task says so.
The old Git folder and the save stay. The server reads a save two times before it
counts as damaged.

The old Git folder stays in `replaced-repositories/<company>` for 30 days. If the
server stops during a replacement, the next start of the server or of any run
completes it. Code that makes a repository in a folder calls
`finishServerReplacements` first. There is a limit
for the size of one copy, for everything that the server keeps, and for the time
of a replacement. The new Git folder keeps `core.worktree` if it names a working
folder of this repository in the same company. If it names another folder, the
server changes nothing.
The server does not change a submodule that Git cannot use. The run log names it,
and commands such as `status` stop, so that unsaved work in it is never hidden.
The check of submodules has a time limit. After that, the task continues, and the
run log says that not all submodules were checked.

A fetch runs from a separate folder in `repository-fetches`. It holds the lock
only while it writes the result.

Commands start no clean-up of their own. After a restore, the server packs the
files of a repository in the background. It removes no commits, and it stops when
a repair needs the repository.
