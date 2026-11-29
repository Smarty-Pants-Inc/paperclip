# Workspace repositories and checkouts

How task workspaces get their directories and repository checkouts, and how caches and finished worktrees are cleaned up.

## Workspace metadata reads

Task detail, heartbeat context, and closed-workspace admission guards read stored
workspace metadata. They do not inspect Git or refresh live runtime health.
Task context includes persisted runtime service state; delivery state is unknown
until an explicit close-readiness or lifecycle inspection computes it. Workspace
detail reads also return unknown delivery state without running Git or contacting
a storage provider. Use close-readiness for current Git safety checks.

## Default Agent Workspaces

When a local agent run has no resolved project/session workspace, Paperclip falls back to an agent home workspace under the instance root:

- `~/.paperclip/instances/default/workspaces/<agent-id>`

This path honors `PAPERCLIP_HOME` and `PAPERCLIP_INSTANCE_ID` in non-default setups.

For `codex_local`, Paperclip assigns new and updated agents an isolated Codex home under the instance root and blocks shared host/company Codex homes:

- `~/.paperclip/instances/default/companies/<company-id>/agents/<agent-id>/codex-home`

Paperclip also persists an empty `OPENAI_API_KEY` override for those agents so a host-level `OPENAI_API_KEY` cannot leak into Codex runs through process inheritance. If an operator explicitly configures `adapterConfig.env.CODEX_HOME`, it must not point at the shared company `codex-home`, `$CODEX_HOME`, or `~/.codex`.

Codex shell commands keep sandbox-injected certificate-trust variables (for
example `SSL_CERT_FILE` and `GIT_SSL_CAINFO`) even though the shell environment
allowlist is constructed before the sandbox injects them. See
[Codex shell certificate trust](sandbox-shell-environment.md).

If the `codex` CLI is not installed or not on `PATH`, `codex_local` agent runs fail at execution time with a clear adapter error. Quota polling uses a short-lived `codex app-server` subprocess: when `codex` cannot be spawned, that provider reports `ok: false` in aggregated quota results and the API server keeps running (it must not exit on a missing binary).

Local adapters require their corresponding CLI/session setup on the machine running Paperclip. Self-hosted instances can install external adapters through the adapter/plugin flow without hardcoded imports in `server/` or `ui/`.

Cloud-managed instances use only adapter implementations supplied by the release image. A tenant server token or the presence of `PAPERCLIP_MANAGED_CONFIG` enforces this boundary. Startup and UI parser requests do not read external adapter registrations or packages. Install, reinstall, reload, remove, and override operations return `403` with `adapter_install_platform_managed`, including for instance admins. Legacy `adapter-plugins.json` files stay untouched and do not change the built-in registry.

### Filesystem access boundary (2026-10-20)

Filesystem isolation belongs to the OS, execution environment, and storage layout.
Paperclip authorizes the current task/run, company, explicitly selected configuration,
execution policy, and repository credentials. It does not infer file permissions from
other tasks or agents that previously used the same directory, overlapping roots,
symlink aliases, or shared Git storage. Existing files under an authorized task root
may be read subject to OS access and API path containment.

Private task records, comments, attachments, run logs, full workspace metadata, and
operation logs retain their app authorization. Workspace `_issuePrivacySources` and
operation privacy metadata protect app-record disclosure; they do not grant or deny
filesystem execution or task-bound file browsing. Current trust and sandbox policy,
publication receipts, binding checks, and lifecycle locks remain authoritative.

## Project Repository Checkouts

Tasks use every distinct repository attached to their project, including repository-only sources with no local folder. Paperclip creates a managed checkout when no local folder is configured. The selected repository remains at the task workspace root. Other project repositories have editable Git checkouts under `.paperclip-repositories/<name>-<key>`. Workspace hints expose each checkout path to the agent. A repository without a configured local folder is checked out as a Git worktree of one shared managed clone per project and repository URL, on its own `paperclip/<id>/<branch>` branch tracking `origin/<branch>`, so its objects are stored once; see [Recoverable disk cleanup](recoverable-disk-cleanup.md#nested-project-repository-worktrees). Existing standalone checkouts keep working.

When an additional repository has a configured local checkout, Paperclip seeds the task copy from its current commit and uncommitted files. Git-ignored files stay out of that copy. Subsequent task edits stay in the task copy. They do not overwrite the configured source folder. Existing task copies retain their work across runs.

Sandbox staging, including Daytona, transfers each repository's Git history and working files. Restore merges files and commits back into each local task checkout independently. Durable sandbox recovery keeps the same repository snapshots. Normal ignore and workspace exclusion rules still apply. A clone failure stops task preparation with an error so the agent does not start with only part of the project.

An interrupted legacy run can retain a file recovery hold after its automatic
replay decision is resolved. The task's recovery notice remains authoritative.
After recovering and verifying files from the original workspace, a board member
with runtime access can record the evidence in that notice. This operation checks
the exact source run and stop receipts, leaves the task status unchanged, and does
not start another run. A chat reply cannot clear the file recovery hold.

Staging preserves relative symlink targets in secondary repositories, including skill links such as `.claude/skills/demo -> ../../skills/demo`. It does not rewrite them to host temporary paths or copy their target contents in place of the link. Daytona still rejects outbound archives with absolute or escaping link targets before extraction.

If a repository is detached or its source configuration changes, its previous task copy is retained under `.paperclip-runtime/detached-repositories/` and excluded from future sandbox transfers. Referenced projects continue to use the separate read-only multi-project workspace behavior.

### Verified project seeds on new sandbox allocations

A newly **created** allocation may skip repository archive upload only after
fresh, bounded verification of its actual contents. This is separate from the
host generation cache and retained-allocation warm stamps. Acquisition remains
literally `created`; only workspace telemetry can say `reused/verified_reuse`.
Per-run durable recovery archives, descriptors, finalization and export remain
on the ordinary path. A seed hit does not remove host packing or persistence.

The feature is absent by default. An authorized operator snapshot publisher may
publish the private server policy file
`<instance root>/native-workspace-sync/trusted-project-seeds-v1.json` after an
independent clean-publication and whole-launch-chain audit. No project/env/task
metadata, remote marker or provider Boolean grants this authority. There is no
API or automatic writer for the policy. Treat control of the server UID as
control of this authority; this is not a defense against a malicious operator or
provider that violates its qualified allocation contract.

The registry is canonical JSON (keys sorted recursively, compact encoding;
trailing newline allowed), version 1 with an `entries` array. Maximum size is
1 MiB, at most 128 entries, no duplicate publication IDs or ambiguous bindings.
The policy directory and regular unshared file must belong to the server UID
and exclude group/other access (normally 0700 and 0600). Linux controllers read
it through descriptor-relative no-follow opens and reject linked ancestry,
changed reads and invalid UTF-8/schema. Other controller platforms currently
receive no candidate; their normal synchronization is unchanged.

Each entry has these fields (unknown fields invalidate the policy):

- `publicationId`: reference to the publisher's independently retained **Publisher
  clean audit** record below. The code trusts this nonempty reference; it does not
  fetch, authenticate, sign or independently verify the audit it names.
- `companyId`, `projectId`, `environmentId`, `provider`: exact authorization scope.
- `accountConfigSha256`: opaque SHA-256 of the controller's canonical effective
  acquire configuration, including account routing, never a returned provider
  account label. For a plugin this is the exact worker config (including any
  effective warm/reconnect settings); for a builtin it is the resolved config.
  Publishers must independently qualify which account/organization that config
  actually addresses. The hash is a binding, not independent account discovery.
  Never put credentials themselves in the policy.
- `source: { kind: "snapshot" | "oci", id }`: existing company-qualified immutable
  snapshot ID or a complete `image@sha256:<64 lowercase hex>` identity. Mutable
  tags/names and conflicting boot selectors cannot authorize reuse.
- `remoteRoot`: exact normalized absolute allocation workspace, not `/`.
- `cleanContract: "paperclip.project-seed-clean/v2"`.
- `launch`: `contract: "paperclip.seed-launch/v1"`, `qualificationId`,
  `executePath` (`plugin` at this revision), `normalizationEvidence`,
  `timeoutEvidence`, and explicit budgets: `launcherMs: 20000`,
  `commandMs: 20000` (the same shared provider envelope, not additive),
  `stdinMs: 0`, `rpcMs: 50000`, `cleanupMs: 0`, `settlementMs: 0`. All six
  qualifications must be literally true: `interpreterAndStdlib`, `shellProfilesAndLoader`,
  `privateStdinAndCleanup`, `normalReturnMeansExited`, `exclusiveThroughStartup`,
  `noStartupWriters`. These are operator attestations backed by audit evidence,
  not self-certifying capability switches.
- `repositories`: 1–256 exact root/managed repositories. Each records `path`
  (empty for workspace root), `headCommit`, `branchName` (null for detached),
  `originUrl` (sanitized reference, or null), and `gitSha256`.

The clean publication must contain no inherited credentials, sessions, runtime
state or boot/task writers. Every repository has a normal internal `.git`
directory, a self-contained valid object graph and sanitized exact identity;
no active hooks, credential config, includes, external object stores/worktree
pointers, private refs or linked/hardlinked metadata. The publisher must audit
these semantic properties and co-publish its metadata digest from those same
bytes. Runtime verification never executes Git or hooks from the seed: it
freshly hashes **all actual** metadata bytes/paths/types/modes against that
reference, then binds the reference's commit/origin/branch/layout to today's
captured controller snapshot. Equivalent repacks can conservatively miss.

#### Publisher clean audit (required recorded publication step)

Before computing/publishing a metadata digest or adding a registry entry, the
**authorized snapshot publisher** performs a separate clean audit on the exact
immutable source. Keep its own private, independently reviewed record, named by
`publicationId`; do not fold it into the launcher qualification or call a runtime
hash match a clean audit. Record publisher/reviewer, time, immutable source ID,
company/project/environment/account binding, each repository's commit, branch,
credential-free remote identity, metadata digest, tool/recipe versions, and the
following counts and pass/fail disposition. A missing record, nonzero count,
unclassified path or uncertain result means **do not publish**. Never read or
remove an inherited session to turn a dirty image into an audited clean one;
rebuild from the clean recipe instead.

The seed-only disqualifying-name policy is deliberately stricter than normal
archive selection. It rejects a name before stat/open/readlink/descent, at any
worktree or Git-metadata depth, even if selected in the controller baseline:

| Names (case-insensitive) | Why they cannot be reconciled as seed content / owning source |
| --- | --- |
| `.env*` | Environment credentials; extends the existing [file-resource denial](../server/src/services/workspace-file-resources.ts#L340-L347) conservatively to all `.env` prefixes, including `.envrc` and templates. |
| `.codex` | Auth/config and conversation home, not just selected source files: [Codex home](../packages/adapters/codex-local/src/server/codex-home.ts#L13-L24), [default home](../packages/adapters/codex-local/src/server/codex-home.ts#L162). |
| `.claude`, `.claude.json` | Claude credentials, account configuration and conversation/project home: [credential copying](../packages/adapters/claude-local/src/server/claude-config.ts#L270-L272), [home config mount](../packages/adapters/claude-local/src/server/execute.ts#L597). This also excludes harmless `.claude/skills` from seed admission, not from ordinary staging. |
| `.pi` | Pi's agent/auth home and retained `paperclips` conversations: [Pi homes](../packages/adapters/pi-local/src/server/execute.ts#L69-L70). |
| `.gitconfig`, `.git-credentials`, `.config/git`, `.config/gh`, `.ssh` | Git/GitHub/SSH credential homes explicitly isolated by the [Codex driver](../packages/paperclip-runner/src/drivers/codex/codex-security-config.ts#L171). `.config` itself is not forbidden; its `git`/`gh` children are refused before entry. |
| `.aws`, `.netrc`, `.npmrc`, `.pypirc`, `kubeconfig`, `id_rsa`, `id_ed25519`, `*.pem`, `*.key`, `*.p12`, `*.pfx`, `.docker/config.json`, `.kube/config` | Existing product [credential-file denial](../server/src/services/workspace-file-resources.ts#L340-L347). No attempt to distinguish a dummy/example key by reading it. |
| `sessions`, `archived_sessions`, `session_index.jsonl`, `history.jsonl`, `state_*.sqlite*`, `thread_history_*.sqlite*` | Actual [preserved Codex session stores and indexes](../packages/adapters/codex-local/src/server/ssh-session-state.ts#L17), including SQLite sidecars. |
| `durable-sessions`, `pi-sessions` | Actual [durable session root](../server/src/services/native-runtime/native-session-executor.ts#L2809) and [Pi session home](../server/src/services/native-runtime/native-session-executor.ts#L662). `.acpx` is also conservatively reserved as a conventional ACPX conversation home; custom renamed homes still require publisher classification. |
| `.paperclip*` (except the stock managed-checkout road below) | Controller/runtime/config and unowned upload state, including `.paperclip-native-config-before` written by [Codex configuration staging](../packages/adapters/codex-local/src/server/execute.ts#L808). `.paperclip`, other `.paperclip-*`, `.paperclip.*` and `.paperclipX...` names are refused before entry access. Unknown owners must not be read or cleaned. |

These are **disqualifiers**, not prune/ignore rules: finding one stops setup,
without fallback-upload permission, admission or deletion. This intentionally
can miss otherwise harmless project directories named `sessions` or `.claude`.
It is not detection of arbitrary secret bytes or custom-named session homes.
Publication must classify those too, including actual `.git/config` bytes.
The sole exception is the exact top-level directory `.paperclip-repositories`
and its one-level checkout names matching the server's shared
[`PROJECT_REPOSITORY_PATH_PATTERN`](../packages/adapter-utils/src/git-workspace-sync.ts):
`^\.paperclip-repositories/[a-zA-Z0-9_-]+$`. Both task repositories and managed
project checkouts use this road; it is not limited to `task-repo-*`. A checkout
declaration cannot name two levels, traversal, dotted or Unicode children. The
container and checkout roots must be directories, not files or symlinks. Each
checkout's ordinary nested content and Git metadata still receive the complete
seed policy: `.env*`, `.git-credentials`, `.ssh`, sessions and every nested
`.paperclip*` name remain disqualifiers before entry access. No whole subtree is
waived. The embedded Python scanner receives the same regex through the shared
seed policy, not an independently maintained pattern.

This seed-only exception does not change ordinary archive/staging behavior. An
authorized controller checkout below its own `.paperclip` instance home remains
usable: host ancestors are not inherited or selected workspace entries.

The [protected-name policy](../server/src/services/native-runtime/native-workspace-seed-path-policy.ts)
covers credential/config files, session stores, and controller/runtime/upload
state through exact names, prefixes, suffixes, parent/child pairs, and SQLite-name
patterns. These rules also match ordinary repository content, for example
`.env.example`, a source folder named `sessions/`, and `*.key` or `*.pem` test
fixtures. Any hit stops setup, so a repository containing such paths must not be
published as a seed: the publisher's clean audit must refuse it before admission
ever encounters it.

Keep the audit's credential/session findings as separate private record files,
one non-secret finding identifier per line, **never credential or conversation
values**. The auditor must account for every path (including ignored files,
metadata, symlinks and alternate/custom homes), not only grep for familiar names.
Record counts with `grep -c`, for example in the audit's private directory:

```sh
# The two finding lists are produced by the independent clean audit, not by
# reading conversations or dumping credentials. Empty files mean zero findings.
# Under set -e, grep exit 1 means zero matches; any other failure must stop.
credential_count=$(LC_ALL=C grep -c '^' credential-findings.txt) || test "$?" -eq 1
session_count=$(LC_ALL=C grep -c '^' session-findings.txt) || test "$?" -eq 1
printf 'credential_findings=%s\nsession_findings=%s\n' "$credential_count" "$session_count" > clean-counts.txt
```

For **each** repository, including private-repository seeds, independently check
that `.git/config` and every fetch/push remote URL contain **no token**, password,
HTTP userinfo, query or fragment. A private repository's token must stay in the
controller's credential path, never in the published image or URL. Check includes,
credential helpers, `extraHeader`, URL rewrites, hooks and object/worktree pointers
without executing inherited Git configuration. Sanitizing the registry's reference
is not proof that the actual config is clean. Retain count-only checks, not raw
config/URL output; for example these conservative `grep -c` screening checks
operate on a pre-audited regular, internal config file:

```sh
credential_config_count=$(LC_ALL=C grep -c -iE 'credential|extraheader|authorization|insteadof|pushinsteadof|include|hookspath|fsmonitor' "$git_config") || test "$?" -eq 1
remote_token_surface_count=$(LC_ALL=C grep -c -iE '^[[:space:]]*(url|pushurl)[[:space:]]*=.*(https?://[^/[:space:]]*@|ssh://[^/[:space:]]*:[^/[:space:]]*@|[?#])' "$git_config") || test "$?" -eq 1
printf 'credential_config_lines=%s\nremote_token_surface_lines=%s\n' "$credential_config_count" "$remote_token_surface_count" >> clean-counts.txt
```

Zero grep counts are necessary screening evidence, **not** semantic proof: a
token in an ordinary-looking path or an obfuscated/multiline configuration can
escape these patterns. The independent audit must inspect/classify config and
remote identities from clean recipe provenance, record zero actual-token
findings, and reject ambiguity. Never log `git remote -v`, config values, raw
findings or a token-bearing URL. There is no publisher/audit tool or signature
verification in this patch. The server checks policy storage/schema/bindings and
**trusts `publicationId` and the publisher's clean audit**; runtime byte attestation
cannot replace that trust boundary.

Both acquisition drivers reserve `nativeWorkspaceSeedSource` in the **new**
lease's metadata, after provider spreads, from the exact effective immutable
source/config and company/environment/run/allocation **only when the private
registry has at least one valid entry**. With absent/empty/invalid policy, neither
constructor inspects/hashes effective configuration for this feature or persists
a new receipt. Forged provider receipts are still stripped. Non-created,
mutable/ambiguous-boot or unbound allocations omit it; provider-forged values
are removed, not adopted. Admission
also requires the company-scoped current execution-workspace's project, active
new lease, matching allocation/root/run and no prior descriptor or recovery.
In-place realization and plugin-task execution do not use this optimization.
Builtin sandbox drivers currently refuse direct execution, so they are always
unsupported/no-candidate for admission even if an operator publishes a builtin
entry. Their creation metadata still strips forged source receipts at the same
controller boundary. No new provider execute API is introduced. Every qualified
plugin path needs real execute-normalization and timeout evidence; unsupported
or undocumented paths remain on today's upload.
Old leases without the new receipt use their existing behavior; old descriptors
and sessions need no migration or reset. The registry alone is not an allocation
receipt, and a receipt alone is not project/clean-content authorization.

**Closed inventory and modes.** Authorized contents are exactly the selected
controller baseline plus the registered `.git` trees and workspace root. Ignore,
heavy-directory and staging exclusions remain archive/baseline policy; they
never hide actual paths in admission. The scanner enumerates all actual paths,
including ignored/pruned trees. Extra ignored files or hidden repositories miss.
Inherited credential/session/runtime names listed in **Publisher clean audit**
are disqualifying without entering/reading them. The same name policy rejects
candidate roots/repository paths and selected baseline expectations. Such state
is never an ordinary content mismatch: no fallback is allowed to inspect or wipe
it. No session is inspected, deleted or adopted to pass.
Seed-only local expectations add the missing directory/root permission bits
(mask `07777`) with no-follow source ancestry and stability checks, without
changing recovery baseline schemas. Regular files compare the same mode mask;
symlinks compare exact targets and are never followed. Git digests include the
`.git` root and all descendant directory/file modes. Canonical digest v2 is
SHA-256 over `paperclip.seed-tree/v2`, then UTF-8 bytewise path-ordered records;
each of path/type/decimal-mode/value is framed as `<UTF-8 byte length>:<bytes>`.
Directory value is empty, file value is the content SHA-256, link mode is `0`
and value is its exact target. Root path is empty.

**Launch and limits.** The complete outer launch chain must be qualified,
including login shell/profiles, loader environment, image-owned interpreter and
stdlib, no startup writers and trustworthy normal-return settlement. Existing
providers can source profiles before invoking a command: `bypassSession` and
Python `-I -S` do not bypass them. The verifier invokes `/usr/bin/env -i
/usr/bin/python3 -I -S -c <trusted-controller-program> <policy>`, cwd `/`, outside
the persistent session. The non-secret policy (nonce, root, repository paths,
bounds) is a single argument capped at 64 KiB. **No stdin is supplied:** the
one-shot provider's separate stdin upload/cleanup path is not entered. The
`privateStdinAndCleanup` qualification must cover this argv-only launch having
no hidden unsafe input scratch. Missing/unsupported qualifications mean no
candidate, not weaker isolation.

A scan has its own 15-second alarm/cooperative deadline, 250,000 total entries,
1 GiB bytes read, 512 MiB/file, depth 128, 64 KiB/record, 32 MiB accumulated
record data, 512 MiB interpreter address-space and 16 CPU seconds. Limits precede
unbounded enumeration/sorting/buffering; no sampled/truncated success. The
provider command request is 20 seconds, including its shell/profile launcher;
that is the launch ceiling too, not a separate additive allowance. Stdin and
input-scratch cleanup budgets are zero because neither operation is requested.
The actual plugin execute normalizer adds 30 seconds for a 50-second RPC budget.
For example the inspected one-shot provider adds a 5-second execute liveness
margin inside that RPC. Normal-return settlement needs no additional operation
(0 ms), but only a provider whose normal return means exited can qualify. Timeout
settlement has **no supported bound/stop/join contract** and is refused, not
followed by upload. There is no hard 15-second end-to-end wall guarantee. DB/config
lookup and local durable preparation are separate existing work, not part of the
scan promise. The qualified provider must supply evidence for the outer launch
and RPC behavior; timeout/disconnect never implies that it killed the command. No raw paths/configs/errors/file bytes
are returned in proof or decision telemetry.

**Three outcomes, before agent startup.** An exact complete proof keeps
`adopt_remote`, creates normal durable recovery state and emits `seed verified,
upload skipped` with zero repository-archive files/bytes. `controlBytes` reports
policy-JSON bytes separately; it is not a total-network-byte counter and excludes
the embedded program and RPC framing.
A complete, exited, ancestry-safe content/identity mismatch uses today's Git
wipe/stage from verified durable archives and the **same captured** baseline/Git
snapshot; if those archives fail verification, the normal rebuild uses that same
capture. Only completed staging emits `verify failed: content|identity, uploaded`.
The fallback preserves existing archive/mode semantics; it does not introduce a
second sync implementation. Unsafe/unproved root or scratch ancestry, inherited
runtime state, races, special/shared files, incomplete scan, abnormal/malformed
proof, timeout/disconnect or lost ownership **stop setup without upload or
admission**. No provisional descriptor or success event is published. Exclusive
ownership and no writers must remain valid through startup handoff; stat checks
are not an adversarial lock.

Existing timing spans remain. Additive spans are `workspace_sync.seed_candidate`,
`workspace_sync.seed_remote_verify`, `workspace_sync.seed_admission`; the bounded
local run-log decision is `run.workspace.seed_admission`. Tracing can be off.
A host-cache hit or a snapshot display label is never proof of zero transfer.
Exact root, current commit **and branch/detached state** are required; there is
no branch rebinding to manufacture a hit. Operators must obtain independent
exact-patch review and real daily-project/allocation/conversation evidence before
enabling an entry. Local regression fixtures alone are not that acceptance.

### Isolated repository object cache

Fresh task-private GitHub HTTPS sources use a pristine upstream object cache at
`<instance root>/repository-object-cache/<company>/<opaque scope>`. The scope
includes the repository URL and current credential fingerprint. Credentials
are not stored in the cache. Other remote providers retain the ordinary clone
path. Existing task sources and local dirty source copies keep their current
behavior.

Every new checkout still contacts the remote with current Git credentials.
`git clone --reference-if-able --dissociate` reuses objects but selects the
remote's current refs and creates independent storage. An unavailable or denied
remote cannot fall back to cached files. A failed reference clone retries once
without the cache and resolves credentials again. Task commits and dirty files
never populate this cache. Reproducibility checks continue to use a fresh upstream object store for
their independent proof; they do not use this cache.

Cache publication is optional and never waits for another publisher. It keeps
at most 64 entries and 4 GiB per company, with 2 GiB per entry. Temporary cache
construction can use one additional entry's space; the existing manifest free
space reserve applies. Priming uses a five-second cooperative work budget and
a 4,096-entry scan allowance; individual filesystem calls and cleanup can
exceed that time. Existing entries and abandoned pending entries count
against capacity. A full, corrupt or unavailable cache leaves ordinary cloning
available. No cache eviction is performed. Credential rotation selects another
scope and can reduce reuse after capacity is exhausted. There is no link from
an admitted task checkout back to this cache, so cache removal cannot remove
task Git objects.

## Workspace Git Scan Protection

Paperclip applies one process-wide scheduler to expensive host-side workspace Git enumeration, including changed-file browsing, runtime/finalization cleanliness guards, and adapter sandbox-sync snapshots. The scheduler defaults to two active scans and a bounded queue of 32. Identical buffered scans of the same canonical worktree share one subprocess, while successful changed-file listings are cached for 10 seconds. Streaming snapshot scans have caller-owned sinks, so they use separate jobs in the same queue and are never cached or coalesced. Correctness-sensitive runtime guards bypass the result cache.

The shared scan subprocess sets `GIT_OPTIONAL_LOCKS=0`, including when a caller supplies an environment. This prevents background `git status` from rewriting the index's stat cache and competing with workspace writers. Git still computes current tracked and untracked changes. Required write locks remain enforced; existing lock files are never removed or treated as stale by a scan. This avoids optional index refresh work but may make later scans repeat stat checks. See Git's [background refresh guidance](https://git-scm.com/docs/git-status#_background_refresh).

Workspace snapshots list ignored paths with `git ls-files --others --ignored --exclude-standard --directory -z` so ignored directory contents do not require a full status walk. Changed, untracked, deleted, and ignored filename lists stream into private SQLite manifests. There is no total filename-list byte limit. The parser and each sink chunk are limited to 64 KiB, and each SQLite connection uses a 1 MiB page cache with disk-backed temporary storage. Records must be complete NUL-delimited UTF-8 paths. Invalid, oversized, or incomplete records fail the scan. Explicit file selection excludes files created after the scan. Buffered browser/guard and referenced-source scan bounds stay unchanged. Snapshot failures retain their typed cause instead of becoming a non-Git-folder result. During pre-provider setup, scan timeouts and queue saturation use the existing two automatic failure retries with a 30-second delay. Cancellation, output limits, and other Git errors stop with specific recovery guidance.


Snapshot scans default to a 30-minute execution deadline, including disk backpressure, rather than the short interactive scan deadline. Set `PAPERCLIP_WORKSPACE_GIT_SNAPSHOT_TIMEOUT_MS` to allow slower storage or larger trees (1 second to 24 hours). Disk capacity, filesystem path limits, Git's own resource use, and this execution budget remain practical limits. Each manifest is admitted with a page allowance equal to one quarter of the available bytes above the host reserve at creation. SQLite enforces that allowance before page allocation, so one snapshot cannot consume all available storage. This is a disk-capacity admission policy, not a fixed filename-list byte or record limit. Nested repository and baseline manifests receive separate allowances from the remaining capacity. Manifest writers also check available disk space before creation and at most every 1 MiB of input thereafter. They stop below a 256 MiB free-space reserve. `PAPERCLIP_WORKSPACE_MANIFEST_MIN_FREE_BYTES` can raise or lower the reserve, with a 64 MiB minimum. Concurrent writers can consume space between checks; filesystem quota and write errors still fail the operation. The scheduler keeps the active slot until the child, pipes, and pending sink write finish. Snapshot failures cancel sibling producers and settle all started producers before removing temporary storage.

Workspace baselines, nested-repository subsets, and merge lookups also use disk-backed manifests. Local archive input uses NUL list files. Deletion replay uploads a NUL manifest and runs bounded argument batches with ancestor symlink checks. Git ignored paths are literal indexed exclusions for staging, baseline capture, and the host merge. Restore transport uses the fixed/configured archive exclusions; it can transfer a remotely created ignored file, but the host merge excludes it. The v2 native recovery descriptor contains manifest references, not file arrays. Recovery checks controller-owned paths and content digests before reading records. Existing v1 descriptors remain readable. Transient manifests are removed on preparation failure and restore completion; native manifests remain until the durable recovery lifecycle is cleaned up.

These bounds apply to application filename storage, not total process memory. Repository metadata scales with the number of managed repositories; directory iteration retains bounded buffers per nesting level. Git, tar, and provider SDKs have their own memory use. Some provider transfer APIs still return entire archive buffers. Legacy v1 recovery and the separately bounded referenced-source ignore resolver retain their older arrays. This change does not claim constant memory for those paths.

Workspace preparation resolves an existing root symlink before reading the snapshot and uses that resolved directory for the rest of the operation. Overlay staging checks the captured root identity and each selected path's ancestors before and after copying. A replaced root or a symlink in an ancestor directory stops staging before upload. A missing source file can be skipped; other source inspection errors stop staging. Selected symlink entries remain symlinks.

Execution-workspace close-readiness and branch-reconciliation status checks allow up to 32 MiB of buffered output. This accommodates nested task worktrees while preserving exact untracked-file counts. Larger output fails the scan and blocks destructive cleanup. Other buffered scan bounds stay unchanged.

Heartbeat configuration, environment selection, and finalization read persisted
workspace records through the company-scoped `getStoredById` service method.
Those reads do not inspect Git, refresh runtime service health, or resolve PR
delivery. Workspace detail responses still load live display state, and the
execution and cleanup boundaries retain their live branch and cleanliness
guards. Close readiness derives ancestry from its existing ahead/behind
comparison, avoiding a second history walk with `merge-base`.

Measure the avoided reads on synthetic workspaces with
`pnpm --filter @paperclipai/server exec tsx ../scripts/benchmark-workspace-record-reads.ts`.
The benchmark checks identical persisted fields and reports wall time and actual
Git command counts. Use `--resident-mib=1536` to exercise a large Node process on
Linux. It measures workspace reads, not end-to-end agent latency.

The cache intentionally trades up to a few seconds of changed-file freshness for stable server latency. The file browser retains an explicit refresh action, does not start its query while the panel or browser tab is hidden, and presents overloads as retryable failures rather than an empty workspace. A full queue returns `503` with code `workspace_git_scan_saturated`; a scan exceeding its wall-clock limit returns `504` with code `workspace_git_scan_timeout`. Both responses include `Retry-After: 1`.

Sandbox Git sync treats only the selected repository root as a clone source. A selected subfolder uses directory sync within that folder, applies the enclosing repository's ignore rules, and does not transfer parent files or Git history.

Environment overrides:

- `PAPERCLIP_WORKSPACE_GIT_SCAN_CONCURRENCY` (default `2`, range `1`–`16`)
- `PAPERCLIP_WORKSPACE_GIT_SCAN_QUEUE_CAPACITY` (default `32`, range `0`–`1024`)
- `PAPERCLIP_WORKSPACE_GIT_SCAN_TIMEOUT_MS` (default `8000`, range `100`–`120000`, buffered scans)
- `PAPERCLIP_WORKSPACE_GIT_SNAPSHOT_TIMEOUT_MS` (default `1800000`, range `1000`–`86400000`, streaming snapshots)
- `PAPERCLIP_WORKSPACE_GIT_SCAN_CACHE_TTL_MS` (default `10000`, range `0`–`60000`)

Structured `workspace_git_scan` logs expose the operation name, a non-reversible workspace-path hash, queue and execution durations, active/queued counts, cache and single-flight use, and terminal outcome. Saturation and timeout warnings are rate-limited so an overload does not create a second logging storm.

## Reconstructable Git cache expiration

The terminal-workspace worker can expire Paperclip-owned isolated Git worktrees
24 hours after every task in their tree is done or cancelled, independently of
PR merge or delivery status. Enable it with
`PAPERCLIP_GIT_CACHE_EXPIRATION_ENABLED=true`. It defaults to dry run; set
`PAPERCLIP_GIT_CACHE_EXPIRATION_DRY_RUN=false` after inspecting the structured
`execution_workspace.git_cache_expiration` logs. Logs report candidate and
reclaimed bytes, base removal, and skip reasons. The existing bounded lifecycle
sweep supplies scheduling and shutdown cancellation.

The eligibility query first rejects paths shared with another execution or
project checkout. This prevents a known shared-path veto from scanning retained
run contexts. Unshared paths still require every existing task, run, recovery,
lease, service and filesystem check in the same lifecycle lock.

Before deletion the worker fetches the exact commit into a fresh object store
using the company's normal Git identity (anonymously when no identity resolves
outside an agent run, which still proves public repositories; a private
repository that cannot be verified keeps its workspace) and commits a versioned restoration
recipe to workspace metadata. Current runs, previews, pending reopening,
unresolved recovery, dirty/untracked files, unknown ignored files, unproven
ownership, and unsupported or unique Git state prevent deletion. Ignored files
can be discarded only when they are repository-ignored regenerable output,
ignored `.claude/settings.local.json` saved as an encrypted snapshot of at most
64 KiB, or a managed project checkout under `.paperclip-repositories/<repo>-<hash>`
whose exact commit, branch, and source identity are saved in the restoration recipe.
Tracked settings, oversized settings, symbolic links, and unknown files remain protected. A checkout qualifies only when its name maps back to one of
the project's repositories and it passes the same checks as the worktree
(clean tree, no hidden index flags, allowed local config, no in-progress
state), stock Git storage (no custom hooks), no linked worktrees, no
unreachable objects, and every commit reachable from its refs or reflogs is
reachable from a current upstream branch or tag, read fresh from the project
repository's URL with the company's Git identity. A checkout that is a worktree of the project's shared clone is
checked against its own `HEAD`, `HEAD` reflog, index and branches under its
`paperclip/<id>/` prefix instead of the clone's storage and other tasks' refs.
Task repositories
(`task-repo-*`) always prevent deletion. Inspection runs Git with
`core.fsmonitor` disabled, so a repository's local config cannot make it run a
command. Standard linked-worktree `FETCH_HEAD` records are retained unless every
referenced commit is an ancestor of the saved HEAD or passes a fresh upstream fetch.
Malformed records, symbolic links, and more than 32 distinct fetched commits prevent
expiration.
Deletion first renames the worktree to recorded trash; restart and reopening
finish that cleanup under the same source/lifecycle locks.

`PAPERCLIP_GIT_BASE_EXPIRATION_ENABLED=true` additionally permits removal of an
owned isolated remote-source base after all consumers expire and all remaining
refs and files are verified reproducible. Shared project clones remain intact.
Normal authorized reopening recreates a missing source and checks out the saved
commit, including nested project repositories, even after upstream advances.
Settings bytes and permissions restore before provisioning; their encrypted payloads
are bound to the company, workspace, and relative path and require the instance
secrets master key. The worker rechecks the complete saved contents before deletion.
A changed workspace is retained and made usable instead of deleting newer work.
Interrupted settings publication and partial nested restoration are retryable.
Normal preparation retains the saved nested repository selection when project
ref or path settings change. A durable contents checkpoint lets provisioning
retry without overwriting files it changed. Expiration records ownership before
publishing native Git locks; restart recovery removes only those owned locks.
Inaccessible upstream produces an explicit
retryable restoration failure. It never substitutes the default branch.
Reopening failures reject the consuming request with HTTP 409 before saving a
comment or changing its task. The response preserves the restoration message, so
the composer keeps an editable draft and permits retry after access is restored.
It also carries `diagnostic: { step, kind }`, and the server log records the same
pair. Both are closed values: `step` names the failed stage (for example
`source_materialize`, `restore_point` or `saved_commit`), and `kind` names the
failure class (`remote_unavailable`, `auth_rejected`, `commit_unavailable`,
`timeout`, `verification`, `filesystem`, `git_command` or `unknown`). They never
contain paths, repository URLs or Git output.
Nested checkout failures retain their original restore step. The checkout
wrapper keeps process error codes and timeout flags privately for classification;
it does not attach the raw command error as a cause or add those flags to the
public error object.

Both enable switches default off. Rollback disables further expiration while
leaving saved recipes and restoration support intact. Recovery archives, runner
backups, non-Git workspaces, and immutable skill snapshots are unaffected.

## Isolated repository source re-home

Workspaces created with a private per-issue clone under
`isolated-repository-sources/` can be moved onto the project's shared managed
clone, after which the private clone is deleted. Enable it with
`PAPERCLIP_ISOLATED_SOURCE_REHOME_ENABLED=true`; it runs only when
`PAPERCLIP_GIT_CACHE_EXPIRATION_ENABLED=true` and defaults off. Set
`PAPERCLIP_ISOLATED_SOURCE_REHOME_DRY_RUN=true` to log candidates without changing
anything. Each attempt logs `execution_workspace.isolated_source_rehome` with its
outcome, skip reason and reclaimed bytes. See
[recoverable disk cleanup](recoverable-disk-cleanup.md#isolated-repository-sources)
for the conditions and the verification it performs.

## Nested clone migration

Tasks prepared before nested project repositories became worktrees of a shared
clone still hold a full standalone clone in each `.paperclip-repositories/`
checkout. Enable `PAPERCLIP_NESTED_CLONE_MIGRATION_ENABLED=true` (default off) to
let the terminal workspace reaper convert those checkouts in open tasks into
worktrees of the project's shared clone, keeping their exact state and local
history, and delete the standalone clones. Set
`PAPERCLIP_NESTED_CLONE_MIGRATION_DRY_RUN=true` to log candidates without changing
anything. Each attempt logs `execution_workspace.nested_clone_migration` with its
outcome, skip reason and reclaimed bytes. See
[recoverable disk cleanup](recoverable-disk-cleanup.md#converting-existing-standalone-nested-clones)
for the conditions, verification and crash recovery.

## Terminal workspace compaction

A finished task often keeps its worktree for a long time: the reaper archives a
worktree only when its delivery is merged and its files are clean, and then only
after the cooldown. Most of a worktree's size is installed dependencies and build
output, not work. Compaction removes those files and keeps everything else, so a
finished task does not hold gigabytes while it waits for the reaper (or forever,
when it has no merged pull request or has leftover files).

The reaper compacts a workspace once per terminal cycle, after
`PAPERCLIP_WORKSPACE_COMPACTION_DELAY_HOURS`. Server startup waits for the
reaper's first sweep, so that sweep never compacts; later sweeps do. A workspace
qualifies when all of these hold:

- the workspace is an isolated linked Git worktree (never a shared workspace or a
  project's main checkout);
- every issue in its tree is done or cancelled;
- no queued or running heartbeat run works on the tree or the workspace;
- no runtime service runs from the workspace.

Compaction removes only directories that have a regenerable name
(`node_modules`, `dist`, `build`, `coverage`, `storybook-static`, `target`,
`.cache`, `.next`, `.nuxt`, `.parcel-cache`, `.svelte-kit`, `.turbo`, `.vite`),
that the repository's own `.gitignore` files ignore (a negated pattern, a global
excludes file, or `.git/info/exclude` does not count), and that hold no tracked
file. A directory with such a name
that does not qualify (for example a tracked `build/`) is searched in turn, so
ignored dependencies inside it still go. It never enters `.git` or
`.paperclip`, and it never follows a symlink. It checks each directory's ignore
status on its own, so dependencies below an ignored parent (for example
`vendor/tool/node_modules`) are found. Its Git reads have a deadline and stop
when the sweep stops. Tracked files, uncommitted changes,
untracked files, other ignored files (such as `.env` or local data), the branch,
and its commits all stay. The workspace row stays active.

The removal is a rename into `.paperclip-compaction-trash` beside the worktree,
made while the reaper holds the workspace lifecycle lock. The reaper checks the
conditions above before the rename and again after it, in the same transaction.
If the task reopened or a run started in between, the directories move back.
Otherwise the trash is deleted. Trash that an interrupted compaction or a failed
delete leaves behind is deleted by a later sweep once it is more than an hour
old. The sweep checks each worktree parent directory at most every 30 minutes,
whether or not anything is left to compact.

A compacted worktree is in the same state as a freshly created one, so when the
task resumes, whatever produced those files the first time produces them again:
reuse runs the workspace provision command (or a repository's
`scripts/provision-worktree.sh`), which can reinstall dependencies when
`node_modules` is missing. Repositories without
a provision command rely on the agent's own install step, as they do for a new
worktree.

## Remote repository admission saves

Remote admission validates each registered repository against its current sandbox,
origin, and pinned commit. A matching descriptor in the committed snapshot receipt
allows admission without another archive upload. New repositories and legacy
repositories without that receipt require one workspace snapshot for the admission
batch. Repository ready receipts publish after the snapshot commits. An upload
failure remains retryable even when the clone directory already exists. Later
workspace saves retain repository coverage only for directories present in the
captured archive. Deleted checkouts lose coverage and can be acquired again.
A failed batch upload marks the affected repository rows as needing repair.
