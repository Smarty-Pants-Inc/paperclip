# GitHub identity during agent execution

Shared agents use the GitHub connection of the person whose accepted instructions they are executing. Task ownership remains unchanged. GitHub is optional: ordinary work can start without a connection. Managed launchers provide a default author for local commits; private checkouts and authenticated API calls still require eligible credentials.

## Accepted instructions and continuations

`run_identity_contexts` records ordered revisions, stored message authors, originating causes, parent contexts, acceptance state, and redacted GitHub outcomes. `heartbeat_runs.active_identity_context_id` selects the current revision. Existing historical runs are not backfilled with inferred authorship.

Human messages use their stored authenticated author. Queued messages retain their delivery order. Accepting steering reserves a pending revision before delivery, then activates it after the provider acknowledgement. Rejected delivery leaves the prior revision active. An uncertain acknowledgement holds new credential acquisition; a later acknowledgement or its authenticated native event receipt reconciles the reservation. Replays cannot reactivate an older revision. Activation locks the task before the run, matching task and queue mutations so concurrent status changes cannot deadlock identity initialization.

Delegated work and interactions persist their originating context. Retries retain the originating run's active context. Background continuations carry their source run; dependency wakes use the task's continuation context, independently of its owner. Scheduled and webhook routines use the routine's responsible person; manual invocations use the caller, and edits preserve the routine's responsible person.

An accepted connection request continues for the addressed person who connected
the account. If an authorized transfer changed that person, the new run records
a connection handoff and keeps the original context as its audit parent.
Declined or automatically closed requests and ordinary approvals retain their
originating identity. Automatic retirement observes the addressee's existing
access; its wake does not attribute work to that person or authorize use of that
person's accounts. A request transfer alone cannot authorize that identity.
Retries keep the previous run's latest accepted context,
even when the retry still references the original request. If that context is
unavailable, a retry that references a connection request stops instead of replaying
the handoff or falling back to another person. An ordinary approval retry
restores the approval's saved originating context when the prior run never
initialized an identity, including an explicitly absent person. Otherwise,
an ordinary retry after a
preparation failure retains its existing responsible-user resolution when no
identity context was initialized. It prefers the source run's stored person
when available and can process newly authorized messages. It does not adopt
the task's old continuation identity. A new explicit operator action retains
precedence.
A transfer grants no
credential access; connection selection still checks the new person's grants and
policies.

## Managed GitHub operations

Executions with managed GitHub configured receive token-free `git` and `gh` launchers. Each launcher invocation resolves one eligible credential from the current run's accepted identity at operation start. A `gh` command's child Git processes inherit that command's captured identity; later steering does not change already-started operations.

When the broker returns a managed credential, `gh repo create`, its
`gh repo new` alias, and `gh repo fork` stop before they run. The message
names the connection's `create_repository` or `fork_repository` tool. Those
tools apply the connection's tool access rules, approvals, owner defaults, and
audit, which a raw `gh` command cannot. The agent then uses Git to push to the
new repository or to clone the fork. `--help` still runs. Without a managed
credential, `gh` runs these commands unchanged. This guidance is not a
security boundary: any command that receives the token can call the GitHub API.

A Custom GitHub App connection's token reaches only the repositories listed on
that connection. An operator adds the new repository or fork to that list
after it exists (GitHub issues no token for a list that names a missing
repository) and before the first authenticated push or clone.

A `git` command that never uses the network does not ask the broker. The launcher reads past the global options, such as `-C` and `-c`, and checks the subcommand against a short list (for example `status`, `diff`, `diff-files`, `write-tree`, `log`, `rev-parse`, `add`, `config`, `branch`, `checkout`). This includes the index comparison and tree writing used by workspace snapshots. An unknown subcommand or option still asks. `commit` and `var` still ask, because the managed author comes from the broker answer. The launcher keeps no broker answer between invocations and never writes a credential to a file. A sandbox's gateway can keep one: see "One sign-in for a run".

A local command can still need GitHub. In a partial (blobless) clone, `git show`, `git blame`, `git log -p` and a checkout of another revision fetch the file contents they need from the origin. For a local `git` command, the launcher sets itself as `GIT_ASKPASS`. Git calls askpass only after every credential helper declines. The launcher answers only for `https://github.com` and `https://www.github.com`. It asks the broker on the first password prompt and keeps that answer in memory for the rest of the command, so one command asks the broker at most once. A command that fetches nothing does not ask the broker. Askpass prompts reach the command's launcher through a Unix socket in a private temporary directory. If that socket cannot be created, each prompt asks the broker itself. Anonymous launchers and launchers without a broker capability do not set askpass.

GitHub credential capture reads the current task, project, and retained trust
policy bindings without transferring saved prompts, runner profiles, results,
or log excerpts. It keeps the existing task/run lock order and accepted-identity
reconciliation. Other identity callers retain their complete execution input,
including the native input required by project creation authorization.

Native runners retain a session-owned broker and launcher path across warm turns. The provider keeps an opaque transport token, not a GitHub credential or the previous run's signed capability. After acquiring exclusive session ownership, the controller binds the broker to the current company, agent, task, and run. Requests cannot choose another run or responsible person. The broker rejects requests while idle and discards credential responses if their run binding changed during acquisition. Each operation still rechecks the live run, accepted identity, grants, and trust policy through the shared credential resolver, unless the operator lets sandboxes keep a sign-in (see "One sign-in for a run"). Changing run IDs alone no longer replaces the provider process; changes to authentication mode, provider credentials, permissions, or other session configuration retain their existing retirement rules.

The session broker listens only on controller loopback and accepts only its authenticated GitHub credential operation. Remote executions reach it through the existing authenticated callback bridge. Its transport and launchers are retired with the provider session. If remote bridge startup fails, anonymous launchers keep ordinary work available; the next run retries setup with a fresh session. Controller restart/cold recovery still uses the existing checkpoint and process-recovery rules; the broker's in-memory authority is not persisted for adoption. A remote launcher reads its broker file again while it retries an unreachable broker, for up to 60 seconds. A command that runs during a controller restart thus uses the replacement broker when the restored controller publishes it. A removed broker file ends the wait at once.

The native GitHub callback bridge uses HTTP/2 only when the server-selected
`enableSandboxDuplexBridge` flag and the sandbox's verified duplex capability
permit it. Missing settings, unsupported providers and failed channel startup
keep the authenticated file bridge. Changing the server flag retires a retained
warm bridge at the next normal run boundary, before a retained instruction copy
is claimed. A lost HTTP/2 channel also makes the broker unavailable and retires
that warm session at its next admission. An unchanged flag and a healthy broker
permit reuse. Normal session cleanup closes the channel as an orderly completion.
This selection changes transport only; operation-time credential checks remain
the same. Local and SSH execution retain their existing transport.

Other adapters continue using the run-scoped signed capability and public broker endpoint. That endpoint rejects browser origins and session cookies, validates a distinct signed runtime scope, and rechecks the company, agent, and live run. GitHub credentials are returned only to the managed command process, never persisted in identity history or injected into the long-lived provider process.

Low-trust executions cannot receive raw GitHub credentials, including dedicated
agent tokens. The broker rechecks current agent, project, task, and retained run
policies before credential resolution. An external guest's internal sponsor is
accountable for the task, but does not authorize using the sponsor's account.
Read-only access must use separately authorized tools that enforce that boundary.

Server-side Git operations and GitHub gateway calls follow the same selection rules. Approved gateway operations retain their signed originating identity. Connection audience and tool policies continue to apply to the selected person's connection. Native catalogs remain stable across identity changes, but each invocation resolves the selected grant again. Personal OAuth secret declarations survive connection pauses and metadata edits.

Native task completion verifies PR merges with the run's current accepted GitHub
identity, using the same live grant and trust checks as managed commands. A
revoked or unavailable managed connection cannot fall back to another identity.
Runs without a managed identity retain the legacy company-token lookup and the
public-repository restriction on instance-wide tokens. A saved work-product
status is never proof of a merge; GitHub must confirm it before completion.
Server-side reassessment may recheck a succeeded run using its persisted accepted
identity and current grants. That check does not permit command credential
acquisition after the run ends.
Completion identity capture uses the same task/run locks and steering
acknowledgement reconciliation as command credential capture. An unresolved
steering reservation blocks credential lookup, including after a run succeeds.

Managed commands disable ambient Git credential helpers, Git global/system configuration, host GitHub CLI configuration, and host SSH identity access. Per-operation GitHub CLI configuration is isolated in a writable configuration directory beneath the managed launcher directory. Missing credentials clear previous author and token values; no teammate, standing delegation, host token, or company-default user's account is substituted. Anonymous/local operations remain available where supported.

OpenCode retains the controller-projected GitHub broker environment through
runner startup and provider startup. Shell operations acquire credentials for
the active run through that broker. They do not require a persistent GitHub CLI
login or inherit an ambient host broker capability.

Claude through native ACPX retains the controller-projected broker URL and
session/bridge capabilities alongside its managed launcher paths through both
the Rust daemon-to-sidecar and TypeScript provider launch boundaries. Both isolated
and preconfigured homes use this transport for shell `git` and `gh` operations.
These capabilities stay out of persisted session environment data. Raw GitHub
tokens remain confined to each managed command; ambient host capabilities and
task-supplied broker overrides are excluded. A working connector tool alone does
not prove that the terminal received its broker transport.

The Rust sidecar launch accepts this transport only for Claude with a nonempty
managed launcher directory. Existing saved sessions retain their profile and
checkpoint format. A running provider needs its normal retirement and restart
to receive the repaired launch environment; reconnecting the GitHub account
does not repair a process that already started without the transport.

Without a managed identity, local commits default to
`Paperclip <noreply@paperclip.ing>`. The launcher writes this token-free default
to a private per-operation global Git configuration file, removed on exit.
Repository identity and `git -c user.name=... -c user.email=...` override it.
The launcher leaves author/committer environment variables unset instead of
guessing the host user's details. `git config --global` changes only this
temporary file; use repository configuration for persistent overrides.
If the private configuration directory or default author file cannot be prepared,
Git ignores the incomplete file. Local commits still require an explicit
repository or command identity when no managed identity is available. A failed
default author write does not remove valid managed credentials. Managed shell profiles
remove empty identity overrides after environment merging, so agents do not
need to unset them per command. A captured managed identity still takes
precedence over repository configuration.

Remote launchers prepend their directory to the execution target's effective
`PATH`. An explicit remote `PATH` override is preserved; otherwise Paperclip
reads the provider's environment before staging the launcher shell files.
This keeps legacy NVM and user-local agent installations available alongside
newer images with system-wide CLIs. The generated shell files retain that
combined path with managed `git` and `gh` first. The launcher directory has
its own CommonJS package scope, so the extensionless Node launchers work
inside repositories that declare `"type": "module"` without changing the
project's package configuration. Sandbox command checks use
the same sanitized environment as execution, so a CLI visible only in the
provider's default environment cannot pass the launch check. Failed path
discovery stops startup instead of silently falling back to a minimal path.

Providers that declare concurrent sync support stage at most three independent
launcher files at once. Other providers keep serial staging. Each file retains
its content hash, upload lock, integrity check and atomic rename. A failed batch
settles all started uploads before startup rejects; later files and the final
permission step do not start. This changes startup scheduling, not credentials
or callback transport selection.

Scripts that previously read a persistent `GH_TOKEN` must use managed `git`, `gh`, or GitHub gateway tools. Managed execution skips legacy GitHub token bindings in agent, environment, project, and routine configuration before secret preflight. Configure personal or dedicated access through the GitHub connection instead. Directly invoking an unmanaged executable or retaining a token obtained during an earlier invocation is outside the managed invocation contract.

## Legacy hosts and networking

When no managed GitHub connection is installed for an agent, standard-trust
local and SSH executions retain that execution host's existing Git and GitHub
CLI credentials, configuration, credential helpers, and SSH agent. Paperclip
does not import controller credentials into an SSH target. Sandbox, plugin,
and low-trust executions do not receive this compatibility fallback. Once a
managed connection is configured, unavailable or revoked access never falls
back to host authentication. Switching modes replaces the provider process
while preserving the settled conversation.

Runner network access is independent of GitHub credentials. The controller
enables networking for standard-trust execution. Low-trust runs and runners
without a controller network decision retain a restricted default. An operator
can set `PAPERCLIP_RUNNER_NETWORK_ACCESS=disabled` to restrict normal execution;
user environment bindings cannot override that decision. Outer execution-
environment network restrictions still apply. The controller projects the assigned worktree's Git metadata paths so
Git can operate without exposing unrelated workspace or provider state. The
sandbox also receives read access to validated provider executable resources
and the target host's DNS and CA files, including resolver symlink targets
outside `/etc`. Provider credential directories remain isolated.

A managed broker outage does not prevent local Git operations. Launchers clear
credentials and run the command without authentication, with a redacted error
category identifying configuration setup, transport, or capability rejection.
They do not retain a previous operation's token or replay a GitHub operation.

Healthy eligible grants for the same stable GitHub account ID take precedence
over duplicates with failed health checks. Credential acquisition can retry
once against another grant for that same principal and account, before any
GitHub operation begins. Run identity diagnostics include the selected
connection and grant IDs, without credential values. Access-refresh conflicts
retry once against current state and never turn a concurrency conflict into
a reconnect requirement.

## Dedicated accounts and diagnostics

An explicit dedicated-agent grant overrides personal selection. Revoked, disabled, unavailable, or ambiguous dedicated grants do not fall back to a person's account. Removing the dedicated configuration restores personal selection.

A dedicated account signs in one agent. The person who connected the account, a company owner or admin, or an instance admin can share it with other agents of the company on the connection's permissions page. Each share is an audited delegation on the dedicated grant. An agent uses a shared account for managed git and for the connection's tools only through that share list: an install of the connection or an app profile binding never gives an agent the account. An agent that has its own dedicated account uses its own account first.

Connection setup and permissions display: “This agent uses this GitHub account for everyone's work, instead of the person giving instructions.” The permissions page lists each agent that uses the account. A person who can share it sees “Share this account with other agents”.

The GitHub permissions page shows repositories across all connected accounts in one scrollable list. It has no account filter or repository search. Repository icons, private-repository indicators, refresh, and GitHub configuration links remain available. The “Add More Repos on GitHub” button opens GitHub’s app installation and repository-access setup.

Multiple eligible connections for the same GitHub account are treated as one
identity, using GitHub's stable account ID rather than its login. The resolver
selects an available grant, preferring the newest authorization with a stable
ID tie-breaker. Duplicate eligibility includes an active credential record with
the correct owner, the OAuth access-token reference, and repository access
metadata. It keeps that grant's credential and connection policy together;
it does not combine repository access or bypass connection audiences. Distinct
accounts or unidentifiable duplicate grants remain ambiguous. Managed commands
print the redacted reason when GitHub access is unavailable, while unrelated
local operations can still proceed without credentials.

Run details show identity revisions and redacted GitHub results: responsible person, selected login when available, personal/dedicated source, and an unavailable reason. Tasks do not receive an additional identity indicator or takeover action.

## Deployment and verification

Deploy the schema, server broker, launcher staging, and runtime environment contract together. Already-running processes retain their original environment; only newly dispatched processes receive the broker contract. Run-scoped capabilities remain valid only while their bound run is active.

Focused coverage lives in `run-identity.test.ts`, `github-operation-credentials.test.ts`, and `github-launcher.test.ts`, alongside the native steering, gateway, routine, and callback-bridge suites. Live acceptance additionally requires two authenticated Paperclip users, two authorized GitHub accounts, and a designated disposable repository for push verification. Local commit metadata and mocked API results do not replace that live push test.

### Release procedure

1. Back up the instance database using the normal deployment procedure.
2. Build and deploy one revision containing migrations 0240–0245, the server broker, managed launchers, and the runner artifacts. Run the standard pending-migration check before admitting new runs. These additive migrations are safe to replay and do not infer authorship for historical runs.
3. Let pre-rollout executions finish with their original runtime contract. New executions must have an active identity context and the managed launcher capability before provider startup.
4. Check one ordinary run without a GitHub connection, then an authenticated GitHub operation. Inspect the run details for the responsible person and credential outcome. Verify a queued continuation on the same conversation.
5. If rollback is needed, finish or explicitly stop executions using the new broker before removing its endpoint. Keep the additive schema and identity history. Do not drop identity columns or tables to roll back application code.

Remote acceptance uses the existing paid runner workflow with a narrow selection. Run it against the same immutable revision as the release; a successful local test does not qualify a different remote runner artifact.

Identity history survives deletion of the originating agent or run, so surviving
subtasks and approvals retain their responsible person. The company foreign key and company-deletion service remove
these company-scoped records when their company is deleted. Run-scoped adapters remove their managed launcher files at the terminal boundary.
Native warm sessions retain their token-free launchers and inactive broker until
session retirement; environment deletion and orderly controller shutdown close
idle owners first. Cleanup failures are logged and do not change the run result.

Remote native sessions verify the GitHub callback bridge from inside their execution
environment before publishing the launcher environment. The probe authenticates
to the inactive broker and acquires no GitHub credential. If the HTTP/2 bridge
fails this startup check, the controller closes it and tries the existing file
bridge once. Both transports use the same live identity and credential resolver.
An unverified final bridge is stopped before anonymous launchers are returned.
This startup fallback cannot replay an agent command. A later HTTP/2 loss
still makes the warm session unavailable for reuse.

## One sign-in for a run

By default every `gh` command, and every `git` command that uses the network, asks the server. With
`PAPERCLIP_GITHUB_KEEP_SIGN_IN_FOR_RUN=true` a sandbox asks once for each repository, and again after 10 minutes at the
latest. Its gateway (the small server behind the callback bridge's file transport) keeps the answer in its memory and gives
it to the later commands of the same run that ask the same question. It writes the answer to no file of its own. This holds
for commands that run one after the other: the gateway has nothing to give before the first answer is back, so several
commands that begin at the same moment each ask the server.

- **Which answers.** Only a GitHub App's token: from the agent's own or a shared agent grant, or from the company's shared
  App while no person has a GitHub grant that the agent could use and no shared App has an audience list. Every other
  answer, and every refusal, is given to one command. So is an answer without the App's bot account, because its
  commits would carry the default author.
- **How long.** For 10 minutes from when it was fetched, however often it is used, or until five minutes before GitHub ends
  the token, whichever comes first. The broker says it in the `x-paperclip-github-keep` header: the run's id and the
  milliseconds. After that the next command asks again (the renewal). An answer that names no end, or one more than eight hours
  away, is not kept at all. The answer holds the token alone: no key of the App, and nothing that could fetch a new token.
- **What that means for a stop, a pause or access that is taken away here.** Without the setting the sandbox gets no sign-in from
  that moment on. With it, the gateway can go on handing out the one it keeps, and stops after 10 minutes at the latest. In
  both cases a token that a command already has works until GitHub ends it, up to an hour.
- **What the renewal does.** The server checks the run, its task's trust setting, the policies and the grants, as at every
  question. Then it normally gives out the same token again: it asks GitHub for a new one only five minutes before the end of
  the old one. So a right that is changed at GitHub itself can show only with the next token, and when GitHub refuses a token
  early, the commands fail until the next one. Both are the same without the setting.
- **Which run.** The launcher names its run to the gateway in `x-paperclip-github-run`. The gateway does not pass the
  name on. The name comes from the file that `PAPERCLIP_RUN_ID_FILE` names, which the provider writes at each turn.
  `PAPERCLIP_RUN_ID` does not count: a provider that goes on into its session's next run still has the first run's. Without
  the file each command asks.
- **When it ends early.** The server orders the gateway to forget everything, with a signal (`SIGWINCH`, which an older
  gateway ignores). An answer that is under way at that moment is not kept either. The order goes out:
  - when the run ends, if the sandbox may have kept something. The run's execution waits for it. If the order does not reach
    the sandbox, no later run uses that session. A run that goes on with another server gets the order from that one;
  - when a connection of the company is added or changed on the server that has the run, because a person's own account can be
    the answer from then on. A change made on another server sends no order;
  - before the server gives a run a person's own sign-in, if the sandbox may still have the shared App's;
  - to every gateway in the sandbox, whenever a bridge (with either transport) or a Runner starts there: at the beginning of the
    command that starts it, so before anything of the agent runs. The server does not have to know what an earlier run left
    behind. This also covers another agent, another server, and a server that died with its run. It is an attempt, not a
    proof: if this order fails, the start goes on, and what was left behind is given out until its 10 minutes are over.

  Another run's first request drops everything too. While an order is under way, and after one that did not arrive, the server
  gives the session no sign-in at all: a command waits for the order, or gets none.
- **A stopped run.** A stop sends no order of its own. The sandbox may be about to stop, and any further command would wake it
  and undo that. When the server that has the run cancels it, it ends the run's bridge at once, with one command, as it
  does without the setting, and what the gateway kept goes with it. If that command does not arrive, a process that still lives in the sandbox
  can use the kept sign-in, until 10 minutes after it was asked for at the latest. A sandbox that has stopped has lost what it
  kept, because it was only in memory. If the sandbox goes on, the next run there begins with the order. A run that would go on in
  the same session sends it first. If it does not arrive, that run starts a Runner of its own instead.
- **A person who connects GitHub for the first time during a run.** If they do it on the server that has the run, the order
  goes out at once. If they do it on another server, no order goes out. With separate servers for the pages and the runs that
  is the normal case. Then, and when an order does not arrive, the run goes on with the shared App's sign-in. This ends at the
  renewal, at most 10 minutes later, or when the run ends, or once the server answers a question of the run with the person's
  own sign-in. What reaches GitHub in that time has the App's name, a commit's author too: the name and the token come from the
  same answer. This is so for the shared App only. A person's own sign-in is never kept.
- **What changes for access.** The server checks nothing while the gateway keeps an answer. What changes during the run counts
  for a repository that the run already uses at the renewal, at most 10 minutes later, or in the next run:
  - a grant, a policy or the trust setting;
  - a quarantine: a task that comes under it during the run, for example through a message from outside, keeps its sign-in in the
    same way;
  - the company membership of the person the run works for. For the shared App it is checked at the renewal. For an agent's own
    or shared grant the server does not check it at any question, with the setting or without.
- **Limits.** At most 32 answers of 64 KiB each. Beyond them each command asks.

The setting is read when a session starts its bridge. It is for sandboxes only. On an SSH host, which many agents can use at
once, in local runs, with the HTTP/2 transport, and with adapters that use the public broker endpoint, each command asks.

## Project authorization for background repository work

Background provisioning and workspace maintenance have no responsible task user.
They must not retain a task's identity. A signed-in project workspace writer can
select their own active, company-installed GitHub Connector grant in project
settings and explicitly authorize the project. The binding stores the exact grant
ID and consenting user, never a credential. Revocation records a project lifecycle
event so subscribed providers can reconcile the change.

The project form asks for an existing connection when a person selects a private
repository for managed storage. Creating the project or saving its repository
selection records the explicit `gitAuthorizationGrantId` in the same transaction,
before background provisioning can observe the change. The account chooser uses
`GET /api/companies/:companyId/project-git-authorizations`; it exposes only the
viewer's eligible grants and repository IDs, with no credentials.

Missing background consent during managed workspace preparation produces a human
GitHub connection card on the task instead of retrying an unspecified storage
failure. Accepting the card rechecks project read/write access and grant ownership,
records consent and the interaction verdict in one transaction, and uses the
normal durable interaction continuation to resume the task. Declining does not
authorize the project or resume execution. A plain chat confirmation cannot grant
this access. Approval preserves authenticated sources and scoped-key/OAuth
restrictions. On Cloud, consent requests and approval recheck current owner
authority and the managed elevation setting for every authentication path.
Cached flags and saved local admin roles cannot confer Cloud owner access;
ordinary project permissions still apply when elevation is unavailable.
The remote authority lookup finishes before approval opens its task transaction.
The transaction rechecks the snapshot's identity and freshness and the managed
setting; it does not refresh remote authority while holding the task lock.
Failure settlement checks the accepted card and current repository
coverage under the task lock, so approval can arrive before or after preparation
fails. An early approval keeps its durable continuation and does not create a
new configuration block. Repository visibility uses one indexed catalog snapshot
per project read, consent check, or preparation check.

An agent can request the same card through `request_human_input` with
`interactionKind: "project_git_authorization"` and `payload: {projectId}`. The
server binds the request to the current task and enforces human consent. Existing
API clients can create a `request_confirmation` interaction with
`payload.projectGitAuthorization: {version: 1, projectId}`. The accepting human
selects one eligible grant in `selectedOptionIds`; an agent cannot accept it.

`GET /api/projects/:id/git-authorization` returns the current binding and only the
viewer's eligible personal grants. `PUT` accepts `{ grantId }` or `{ grantId: null }`.
Agents cannot create this standing consent. Project workspace writers can remove it.
Core rechecks membership, Connector installation/enablement, grant status, and
repository metadata on each background use. Public repositories never require
a connection or credential. Private repositories wait for authorization before
provisioning starts, so missing consent cannot leave a failed anonymous clone.
Repository selections retain the same visibility metadata used by the UI lock.
Legacy workspaces use existing Connector catalog metadata, with anonymous
GitHub discovery only when visibility is unknown. Unknown visibility defers
provisioning; it is never assumed public. It never substitutes another grant
when the selected one fails. Replacing a grant requires explicit reauthorization.
Project consent follows the selected connection's current GitHub repository access,
including repositories added to the project later. It does not create a second
repository approval list. Project repository editors may add sources within that
connection's access; manage permitted repositories in the GitHub connection.
Background export also rechecks the consenting user's project read access and the
project's existing trust policy. Low-trust or unverified projects cannot export a
raw credential through standing consent.
Cloud owner access is rechecked through current Cloud authority and the managed
owner-elevation setting on every private background export; saved local admin
roles cannot replace that authority. An unavailable authority check cannot confer
owner access, though explicit project membership still applies.

The trusted plugin capability `projects.git-credentials` enables
`ctx.projects.resolveGitCredential(projectId, workspaceId, companyId)`. The host
binds requests to the active project lifecycle or workspace operation; data, UI,
tool, and proactive calls do not carry this authority. Repository URLs come from
stored project workspaces. Foreground preparation uses the live run's accepted
identity and standard trust checks, even when background project consent exists.
Maintenance ignores originating run/agent context and uses project consent only.
Core delivery-proof cleanup uses the same project consent before contacting GitHub,
bound to the provider's stored source project and repository. It repeats authorization
for the final proof before removal; a changed source or revoked grant retains storage.
After archival, existing consent remains usable only for host-issued workspace
inspection and removal. New provisioning and new consent remain blocked.

A background refusal that only a person can clear carries a closed reason in the
JSON-RPC error data: the project has no GitHub authorization, the selected
authorization is gone, it does not include the repository, or its credential is
unavailable. `readHostCallRefusalReason(error)` from `@paperclipai/plugin-sdk`
returns `git_authorization_required` for these refusals and `null` for every
other failure, including scope, trust-policy and transient errors. A credential
lookup that fails temporarily, such as while another request refreshes the same
OAuth grant, is a transient error and carries no reason. A storage
provider can use it to report `credential_unavailable` instead of waiting for
storage that cannot be provisioned until someone authorizes or reconnects GitHub.
Core's message text stays in the RPC message; plugins must not parse it.

The provider receives a transient GitHub token with its existing provider
permissions. This is not a repository-scoped or read-only token minting API.
Only grant-listed repositories can trigger background export. Plugins must never
save tokens in entities, state, configuration, operation receipts, or logs, and
must send them only to trusted execution infrastructure over HTTPS. Revocation
prevents subsequent credential acquisition; it cannot recall a token already
sent to an in-flight operation. Existing tasks and Git credential fallback rules
outside this plugin API are unchanged.

### Plugin-owned task command environments

Task-only environment plugins negotiate `githubCredentialBrokerVersion: 1` and
receive the current run's broker capability through structured preparation.
Core does not prescribe executable names, files, scripts, or a staging layout.
The plugin owns its command implementation and isolates ambient host identity.
See [the plugin broker contract](plugins/PLUGIN_RUNNER_EXECUTION.md#operation-time-github-credentials).
These task providers use the signed, run-scoped public broker endpoint; they do
not require the controller's remote shell or session callback bridge. Warm task
preparation replaces the capability before the next run's commands. Credentials
are still captured separately for each operation through the same live resolver.
