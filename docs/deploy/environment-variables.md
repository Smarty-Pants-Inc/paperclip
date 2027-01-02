---
title: Environment Variables
summary: Full environment variable reference
---

All environment variables that Paperclip uses for server configuration.

## Server Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `3100` | Server port |
| `PAPERCLIP_SERVER_ROLE` | (unset) | Only read when cross-process work is enabled. `api` serves HTTP and WebSockets without claiming runs or running controller queues. `controller` owns runs and runs background queues. Unset preserves the combined server. When cross-process work is enabled, other values fail startup. See [Split server processes](#split-server-processes). |
| `PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS` | (unset) | Comma-separated https origins of the servers that links between a person's primary agents may name, beside this server itself. Unset: links stay inside this server. A server taken off the list is not called and not answered from the next start. Links also need the server's own switch, `enablePrimaryAgentLinks`, which is off until an instance admin turns it on. |
| `PAPERCLIP_CROSS_PROCESS_WORK` | (unset) | Set to `true` on all processes of a shared instance. Run-owning processes need a current dispatch lease to claim queued runs. They do not yield to the newest process. Every process, `api` included, also needs the controller instance lease, which lets peers recover a stopped process's runs and claims: with `PAPERCLIP_CONTROLLER_INSTANCE_LEASE=off`, startup fails. For a persistent instance directory, this also enables PostgreSQL work notifications. |
| `PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS` | (unset) | Read only when `PAPERCLIP_CROSS_PROCESS_WORK=true`, and then required. Comma-separated `host:port` or `host:port/database` entries naming every database endpoint the server connects to. Each listed endpoint must reach PostgreSQL directly, with no transaction or session pooler. Startup fails when the list is missing or does not name an endpoint in use. On Supabase, list `db.<project-ref>.supabase.co:5432`, never a `*.pooler.supabase.com` host or port 6543. |
| `PAPERCLIP_CONNECTION_CONTENT_DELETION` | (off) | Deletion of what agents read through connections. Off unless set to the exact text `on`. While it is off nothing is deleted and no deletion is queued: Delete data is refused and its button is hidden, and no run log, run record, run event or saved response is touched. If a Google Workspace connection's access ends (grant revoked, connection removed, member removed, instance removed, or Google reports access ended), or a user asks for a deletion, a task is raised at once for the agent named in `PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS`, and that agent takes the case to the product owner the same hour. There is one task per connection and start while it is open: the same start again for that connection (another request, another grant revoked, the enrollment page read again) is recorded on the connection as repeated and raises no second task; a different start raises its own task; instance removal is raised once per connection. The task names the connection only by the first 8 characters of its id. The case is recorded in the same transaction as the access change (if that record cannot be written, the access change fails and reports the error), and the connection content deletion queue's worker writes its task; a task whose write fails, or waits more than 10 seconds on a lock, is tried again once 30 seconds have passed since its failure (a pass may take longer, so this is not an exact interval), without holding back other cases, and on the next start. The task-content deletion queue stays paused, and work recorded for it earlier waits; a removed task's content cleanup is still recorded, and it waits. Ordinary storage cleanup keeps running for stored files queued as files (a removed attachment's file, a deleted company's or removed task's stored files); run logs, saved responses, and stored objects queued before this change (whose kind cannot tell a file from a saved response) wait. Not covered by this setting: Google technical information retention keeps running. After 30 days it clears the error text of Google tool calls, of their tool-call events and of the task interaction results linked to them. It clears Google connections' health text and strips their catalog entries after 30 days, or at once for a removed connection, and it drops a revoked Google grant's OAuth details at once. Set `on` on every API and controller and restart them all to delete; starting any controller with `on` can process earlier waiting work, including deleting run logs. Until the saves of whole conversations (`native_harness_backups`, and each server's own folder of them) and the history store lose deleted content as well, this stays off on every server of another org: what it called deleted would still be there. Nobody turns this on, on any server of ours, without the product owner's word in the register. Turning it on is an exception to the product owner's rule that a trace is never deleted or altered. Nobody removes or revokes the Google Workspace connection 34fa0e0f without the product owner's word. |
| `PAPERCLIP_CONNECTION_CONTENT_DELETION_CASE_AGENTS` | (unset) | Comma-separated agent ids. While `PAPERCLIP_CONNECTION_CONTENT_DELETION` is off, a deletion that was asked for or that access ending would have started is raised as a task assigned to the first listed agent that belongs to the connection's company and can be assigned work and run now (not terminated, pending approval or paused). Ids match whatever their letter case. Name exactly one agent for each company that has connections, and check that before rollout: with none there, the task is left unassigned and the server logs a warning, and naming an agent later does not reassign it, so assign it by hand. |
| `PAPERCLIP_JOINED_TURN_USER_IDS` | (off) | Account ids of people who write into each other's running turns, separated by commas. Another person's message waits for a run of its own while the agent works for somebody who ever had a sign-in of their own. When its writer is on this list, the sign-ins of the others on it are no reason to wait. Those of anybody else still are, and for a writer who is not on the list nothing changes. It opens no account: what the agent may use follows the same rules as for any message that joins a turn. Read once at startup. Set the same value on every process. |
| `PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS` | (unlimited) | Optional positive integer. Ignored unless `PAPERCLIP_CROSS_PROCESS_WORK=true`. Limits new queued-run claims based on how many running runs this process owns. It does not change an agent's run limit or stop a run already in progress. It requires the heartbeat scheduler, the same rule as `PAPERCLIP_SERVER_MAX_RUNNING_RUNS`: a run-owning process with `HEARTBEAT_SCHEDULER_ENABLED=false` refuses to start. |
| `PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS` | (unset) | Comma-separated agent IDs, one for each company. That agent gets one task when a person's message in its company still has no answer and nobody else is left to tell: the message's agent has no lead, was told twice, and five minutes have passed, or neither that agent nor a manager can be given a task. The task names the person, the agent and the waiting time, never the message's text. Unset, nobody is told in these cases. Read at each use; changing it takes a restart. |
| `PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE` | (off) | On with the exact text `true`, off otherwise; read at every pass. It does something only under `PAPERCLIP_SERVER_MAX_RUNNING_RUNS` or `PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS`. On: a free place goes to the agent with the fewest runs at work, among equals to the one whose oldest startable run has waited longest, also when another agent's run has just ended or was just made; it is one place a turn while anybody else waits. Runs of critical tasks, runs that carry a broken-off one on, and runs that a person asked for (a comment in the task, a mention, Retry, a new task that the person made) go before that line, a person's first, but together they get every second place at most while others wait in it (each process counts the places that it gives); a message from outside does not. A person here is an active member who has an agent of their own. A person's own agent and own chat never wait for it. Off: an agent may stay in front by an old run that cannot start, and an ended or new run asks for its own agent first. |
| `PAPERCLIP_RUN_SLOTS_BY_PRIORITY` | (off) | Optional positive integer, for example `10`. While `PAPERCLIP_SERVER_MAX_RUNNING_RUNS` or `PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS` limits runs, a free place goes to what a person asked for (and to a turn that goes on with it), then by task priority, then to the longest wait. A person is a user of the company who is not on its list of service accounts (`serviceAccountUserIds`); a message from somebody else, or an event that comes by itself, goes by its task's priority. Every so many places, by this number, one goes to the run that has waited longest, whoever took the others. When a start fell before its agent could begin, the agent's next run of that task goes on with the time it had waited and with the person who asked for it, unless somebody has worked on the task since; after three such falls in a row the time counts anew. Each process counts the places it gives itself, so several processes together keep the same share however unevenly they start runs, less at most the rounds they have not finished. A task that waits for its agent then shows no place in line. Unset or `off` leaves it off; any other value does, too, and the log says so. Set the same value on every process that starts runs, and on every process that serves pages, also where no limit is set there. |
| ↳ Instance setting `general.runSlotsByModel` (not an environment variable) | (unlimited) | Only with the priority line above. An instance admin can `PATCH /api/instance/settings/general` with `{"runSlotsByModel":{"claude":4,"gpt":2}}` to limit ordinary Anthropic and OpenAI turns across all processes, still within the existing limits. Optional `claudeHelpers` and `gptHelpers` also limit the turns of coders on Claude and on GPT: agents with the engineer role, and agents of any role with a `codingGroup` in their `metadata`. They need room under both numbers of their maker, even if they have direct reports. Other agents use no helper places. Both General and the [delegated endpoint](../api/companies.md#model-run-slots) merge keys. Multiple agents in one company may each hold a separate explicit grant. Omitted keys keep their old values; `null` removes a limit. Only an instance admin can set zero to pause ordinary starts. Send `{"runSlotsByModel":{"claude":null,"gpt":null,"claudeHelpers":null,"gptHelpers":null}}` to clear all limits in General. Changes wake the queue without a restart and stop no running turn. When a maker is full, every ordinary start on that maker waits, leads too. The next free place goes by rank as always: priority first, every Nth place to the longest wait that may run. Skipped runs keep their age. The assignee's task model takes precedence over its agent model; a running turn's reported or launched model takes precedence over both. Members' own agents, personal chats and what a person asked for neither wait for nor count against these numbers. |
| `PAPERCLIP_CODING_PROVIDER_CHOICE` | (off) | On with the exact text `true`, only with the priority line above and a limit for `gpt` in `general.runSlotsByModel`. A coding task that has not begun then starts with a coder of the same company and the same `metadata.codingGroup` who has room: on GPT first, then on Claude. A task with the label `coding.size` = `small` goes to a coder on a Gemini model first. Such a coder may run as many turns at once as its own setting allows. A task that names a computer, a saved folder or adapter settings of its own never moves to or from a Gemini coder. What a person created or asked for never moves. |
| `PAPERCLIP_CODING_EXCLUDED_PROJECT_IDS` | (unset) | Comma-separated project ids whose tasks that choice never moves. |
| `PAPERCLIP_BIND` | `loopback` | Reachability preset: `loopback`, `lan`, `tailnet`, or `custom` |
| `PAPERCLIP_BIND_HOST` | (unset) | Required when `PAPERCLIP_BIND=custom` |
| `HOST` | `127.0.0.1` | Legacy host override; prefer `PAPERCLIP_BIND` for new setups |
| `DATABASE_URL` | (embedded) | PostgreSQL connection string |
| `PAPERCLIP_HOME` | `~/.paperclip` | Base directory for all Paperclip data |
| `PAPERCLIP_INSTANCE_ID` | `default` | Instance identifier (for multiple local instances) |
| `PAPERCLIP_DEPLOYMENT_MODE` | `local_trusted` | Runtime mode override |
| `PAPERCLIP_DEPLOYMENT_EXPOSURE` | `private` | Exposure policy when deployment mode is `authenticated` |
| `PAPERCLIP_API_URL` | (auto-derived) | Paperclip API base URL. When set externally (e.g., via Kubernetes ConfigMap, load balancer, or reverse proxy), the server preserves the value instead of deriving it from the listen host and port. Useful for deployments where the public-facing URL differs from the local bind address. |
| `PAPERCLIP_CHAT_WEBHOOK_PUBLIC_URL` | (Paperclip public origin) | Optional HTTPS origin for native chat provider webhooks when ingress and Paperclip use different hosts. Must have no credentials, path, query, or fragment; invalid configuration refuses startup. Used only for provider callback URLs, not app links, authentication, trusted hosts, or identity confirmation. In `authenticated` mode with `private` exposure, also add the ingress hostname to `PAPERCLIP_ALLOWED_HOSTNAMES`. Otherwise the private-hostname guard rejects provider callbacks with 403 before they reach the webhook route. The guard reads `X-Forwarded-Host` before `Host`, so a reverse proxy that rewrites `Host` but forwards the original `X-Forwarded-Host` still gets 403. |
| `PAPERCLIP_RUNNER_PUBLIC_URL` | (unset) | Explicit `wss://` base URL used only when a remote `paperclip_runner` target dials Paperclip directly. Paperclip appends `/api/runner/v1/connect/<runId>`; the reverse proxy must forward WebSocket upgrades for that route. This value is never inferred from request headers. Daytona ignores it and uses provider ingress. |
| `PAPERCLIP_RUNNER_CA_BUNDLE_PATH` | (unset) | Optional PEM CA bundle for direct runner WSS. Platform roots remain enabled. There is no insecure TLS bypass. |
| `PAPERCLIP_RUNNER_REMOTE_BINARY_PATH` | (host build) | Host-local path to a `paperclip-runnerd` artifact built for the remote target OS and architecture. Required when Paperclip and the remote sandbox do not share a compatible platform; build metadata and the required transport mode are verified before launch. When the sandbox image already has a `paperclip-runnerd` with the same SHA-256, Paperclip uses that copy and does not upload this file. |
| `PAPERCLIP_RUNNER_REMOTE_CODEX_PATH` | (unset) | Optional host-local path to a Codex executable built for the remote target OS and architecture. For remote Codex-backed runners, Paperclip stages and verifies this executable beside `paperclip-runnerd`. |
| `PAPERCLIP_RUNNER_REMOTE_CODEX_NPM_SPEC` | (unset) | Optional pinned npm package spec (for example, `@openai/codex@0.177.4`) installed inside each fresh remote lease when its Codex harness is not baked into the sandbox image. Mutually exclusive with `PAPERCLIP_RUNNER_REMOTE_CODEX_PATH`; Paperclip verifies the installed executable before starting `runnerd`. |
| `PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH` | `/opt/paperclip-runner/provider-pack` in Docker; otherwise unset | Host-local path to the immutable provider pack built by `pnpm --filter @paperclipai/paperclip-runner build:provider-pack`. Stamped standard Docker images include the pack; downstream compositions and the `cloud` target inherit it. Unstamped local Docker builds skip pack generation. The pack includes its target-built Node 24.11+ runtime, locked production dependencies, OpenCode proxy/executable, and ACPX sidecar. Remote OpenCode and ACPX fail closed without it. A preinstalled pack is accepted only when its complete digested manifest matches this build-owned pack; otherwise Paperclip stages this pack into the sandbox. |
| `PAPERCLIP_KEEP_TURN_END_BACKUP_SINCE` | (off) | The UTC time from which a warm session that closes unchanged keeps the backup its last turn stored, for example `2026-12-23T00:00:00Z`. Before that time it is off. Needs S3 storage with object versions; without them, and in any doubt, the close saves in full as before. For each company, the first such close of each server process, and one in twenty after it, saves in full all the same and compares the two backups. If one differs, every server saves that company's sessions in full again, reports `native_harness_backup_turn_end_differed`, and stays so until this is set to a later time. Set the same value on every process that owns runs. |
| `PAPERCLIP_HIDDEN_SETTINGS` | (unset) | Comma-separated settings surfaces to hide from the UI and floor at the API, for operators hosting Paperclip for others (managed cloud, internal shared server). See [Hiding settings surfaces](#hiding-settings-surfaces). |
| `PAPERCLIP_UI_FLOAT` | (unset) | `true` serves the web app with the Float look, for everybody on this server. Works only on a build whose page lists UI themes; any other build ignores it. While it is on, the browser setting Legacy UI has no effect and is not shown. Takes effect at a restart. |
| `PAPERCLIP_SETTING_DEFAULTS` | (unset) | JSON object replacing the schema default of selected instance settings, for hosting operators. See [Operator setting defaults](#operator-setting-defaults). |
| `PAPERCLIP_DEBUG_WORK_SIGNALS` | (unset) | Diagnostic only. Comma-separated allowlist of work-signal topics, each optionally followed by `:N` (for example `stranded-assignments:10,run-dispatch`). For each listed topic the server writes JSON lines to stderr: every work signal (topic and hint), with the caller stack on one signal in N (default 20); remote and reconnect notifications; direct settled publishes; and the recovery queues' loads, checks and direct wakes (direct wakes always carry the caller stack). Logged values are internal ids only (company, issue, run), never secrets or user identifiers. Stack frames keep their raw file and line positions, so bundled builds map them offline with that build's source map. Each topic and event pair is capped at 10 lines per second; a `suppressed` line names the dropped event and its count. The value is read once at startup, so enabling or changing it requires a restart. Unset or empty disables it completely. |
| `PAPERCLIP_MALLOC_TRIM_INTERVAL_MS` | (off) | On Linux with glibc, ask the allocator to return freed pages to the OS. Read once at startup. Only positive, finite numbers enable it; the delay is clamped to 1,000–2,147,483,647 ms and starts again after each call. If `koffi` or `malloc_trim` is unavailable, the server warns once and continues without trimming. Calls run in Node’s worker pool but can contend with the main thread for allocator locks. Each `malloc trim` log records `mallocTrim.ms` (elapsed time including queueing), `beforeMiB` and `afterMiB` (process RSS). |
| `PAPERCLIP_MANAGED_CONFIG` | (unset) | Trusted deployment configuration for managed features, plugins and environments. See [Managed sandbox reconciliation](#managed-sandbox-reconciliation). |
| `PAPERCLIP_MODEL_POLICY_FILE` | (unset) | Path to the deployment's pinned model-policy table (JSON: `version`, `sha256`, `rows` with `class`, `v1_roles`, `v2_roles` (agent roles), optional `v2_agents` (agent ids), `v2_points` (`hire`, `task_create`, `task_reassign`) and the allowed `{provider_family, model, thinking}`, `floors` (required, not empty) as model pattern to minimum level, and `exceptions` with `seat_or_role`, `model`, `thinking`, `until` and an http(s) `link`). When set, hires and hire proposals or decisions for model-selecting adapters check the model and reasoning level, including direct creates and imports of new agents. Agent task creation and reassignment to native Pi also check the pair. The row or an unexpired exception for the agent, role or class must allow the pair, at or above all matching floors; otherwise the request gets `422 model_policy_required`. Its row is the one whose `v2_agents` lists the agent (at every point; an agent on two rows is refused), else the one whose `v2_roles` holds its role and whose `v2_points` holds the point. An agent and role on no row are refused. Set together with `PAPERCLIP_MODEL_POLICY_SHA256`. |
| `PAPERCLIP_MODEL_POLICY_SHA256` | (unset) | Expected digest: the table's own `sha256` field and the SHA-256 of its canonical `{version, rows, exceptions, floors}` (sorted keys, compact separators, UTF-8) must both equal it. A missing, unreadable, malformed or mismatched file refuses the hires and assignments covered by the policy (`503 model_policy_unavailable`). With neither variable set there is no policy; with only one set, the server refuses as above. |

For hires, list the exact ID that the harness uses. If a harness uses a bare
ID, list that ID and its floor in the table as needed; a qualified entry does
not also allow its bare name. Native Pi still requires `provider/model`. An
adapter with a named model but no recognized reasoning setting cannot supply an
allowed pair. The hire check does not apply to setup drafts, opaque integrations
without either setting, or stock onboarding, built-in, and plug-in provisioning
when the provisioning request supplies neither field. A linked approval can replay
such server-provided defaults only if it still matches the pending adapter and config.
Edits to existing agents are not hires.

With a model policy pin, plug-in task creation and updates check an explicit
native Pi model or reasoning override against the assignee's policy row before
saving. A disallowed override returns `model_policy_required` to the plug-in.
Tasks without a model or reasoning override and instances without a pin keep
their existing behavior.

Daytona connectivity for `paperclip_runner` uses authenticated provider
WebSocket ingress and follows the instance experimental setting
`enableNativeRunner` (default `false`). There is no separate ingress opt-in.
Disabling Paperclip Runner blocks fresh native starts while persisted native
runs retain their recovery path. The deprecated `enableRunnerPreviewIngress`
key remains accepted in stored and managed configuration for version-skew
compatibility, but it has no runtime effect. The setting has no effect on
legacy adapters or callback bridges.

### Split server processes

For a split server on one machine, use a persistent instance directory (not
volume-free mode). Point both roles at the same PostgreSQL `DATABASE_URL` and
instance directory, set `PAPERCLIP_CROSS_PROCESS_WORK=true` and
`PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS` on both, and give
each its own `PORT`. Send public HTTP and WebSocket traffic
to the `api` process. Keep the `controller` port private (for example, bind it
with `PAPERCLIP_BIND=loopback`); the controller still serves local Runner
callbacks on that port. Keep the heartbeat scheduler enabled on controllers. A
controller does not defer a queued run to a warm peer until its dispatch worker
can wake it again at the end of the preference window. For an ordinary
follow-up, peers give the controller holding the saved warm session up to 12
seconds after the later of enqueue or the previous run's finish. This lets it
finish cleanup and claim the follow-up. A closed or idle-expired session or a
controller no longer dispatching gets no preference. A full owner retains the
original five-second grace for ordinary work because the previous run may still
be releasing its environment. The grace does not prove cleanup completed. Use the
same `PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS` on all controllers so peers
estimate room consistently. A member's primary agent and personal chat retain
their capacity bypass and can still resume on a full owner.
The role does not override bind settings or Cloud HTTP and WebSocket admission.
Without `PAPERCLIP_CROSS_PROCESS_WORK=true`, the role setting is ignored.

API writes wake registered controller queues after commit, including claim
lease expiry and managed pool changes. A manual plugin trigger returns the ID
of a pending run. Once a controller claims it, loss of that controller marks
the run failed with an interrupted-outcome message. It does not replay the
invocation. A new manual request or a future scheduled occurrence can run.

Import applies execute on the process that accepted the apply request. Restarting a
peer does not release a live claim. After proven owner loss, verify whether
the import had effects before retrying. In the owner's PID namespace, import
and plugin recovery check the recorded OS process identity. Elsewhere, for
example after a host reboot or a container replacement, they check the owner's
controller instance lease: an owner that stopped, or that another process
fenced after its lease lapsed, is gone, and a fenced owner can no longer write.
A newer process fences an older one. To prove a claim of an `api` process
gone, a ready controller also fences that process when it is newer, while the
claim still exists.
So an `api` process also keeps the controller instance lease while it holds an
import, and like a controller it exits if it cannot renew the lease for 60
seconds while it holds one. A claim commits with its process's instance row,
and a fenced or stopped process cannot claim. An execution whose claim is unprovable is not
taken over automatically.

An import still applying, or a plugin job still queued or running, without a
claim was started by a server without cross-process work, which records none.
A process with cross-process work fails such work as interrupted, without
replaying it, if the work was last written before that process started:
imports at startup and when their status is read, plugin jobs when the job is
next dispatched or triggered. Mixing servers with and without cross-process
work on one database is unsupported for this reason: such a server's
in-flight work can be marked interrupted while it still runs. Drain in-flight
work before upgrading from a release without claim ownership, or switching
cross-process work on or off.

With cross-process work enabled, the API can send Stop, queued-comment steer,
answers, and approvals to the controller that owns the native run. Stop and
steer report success only after the owner records its acknowledgement. If the
wait expires, the API reports that the command is pending. The command remains
on the run for the owner or its replacement. This does not enable the
volume-free deployment handoff.

When cross-process work is enabled, a controller renews its 20-second dispatch
readiness lease every five seconds, even if it is the only controller. Draining
clears readiness without ending ownership of active runs. Queued follow-ups for
warm native sessions prefer the previous owner briefly. After this window,
another controller with capacity can claim the run.

Size PostgreSQL for the sum of the process budgets, migrations, and other
clients. For this configuration, budget the following connections per process:

| Source | `api` | `controller` |
|--------|-------|--------------|
| Main pool | `DATABASE_POOL_MAX` (default 10) | `DATABASE_POOL_MAX` (default 10) |
| Private pools (conservative allowance, including file storage) | 9 | 9 |
| Dedicated locks (including nested and idle connections) | `2 × DATABASE_DEDICATED_CONNECTION_MAX + 4` | `2 × DATABASE_DEDICATED_CONNECTION_MAX + 4` |
| Notification listeners | 1 shared listener; no durable resource-callback listener | 1 shared listener and up to 1 durable resource-callback listener |
| Total budget with defaults | 72 | 73 |

These are planning numbers, not hard caps. See
[Connection pool settings](/deploy/database#connection-pool-settings) for
admission exceptions and additional connection owners.

### Webhook-only chat ingress

Keep `PAPERCLIP_PUBLIC_URL` (or the explicit authentication public URL) pointed
at the Paperclip instance. If the instance is private, set
`PAPERCLIP_CHAT_WEBHOOK_PUBLIC_URL=https://chat-ingress.example.com` and forward
only `POST /api/chat-webhooks/*` from that host. Provider signatures still gate
ingress; this variable does not expose routes or grant provider access.
Never forward the private `local_trusted` instance through a public tunnel.

In Paperclip Cloud, chat callback URLs and account-linking URLs follow the
instance's signed canonical origin after a warm instance is claimed, without
requiring a restart. An explicit `PAPERCLIP_CHAT_WEBHOOK_PUBLIC_URL` still takes
precedence for provider callbacks only; Paperclip links follow the claimed origin.
Existing provider-side callback settings must be updated if they were created
with an old URL.

Task links in external messages require an externally safe HTTPS Paperclip URL.
Local/private Paperclip URLs are omitted with instructions to open the task in
Paperclip; the public webhook host is never substituted for a user. Identity
confirmation takes place in Paperclip and requires the user to be able to reach it.

### Preinstalled remote runner images

Remote sandbox images may preinstall `paperclip-runnerd`, `codex`, and the
provider pack at `/opt/paperclip-runner/provider-pack` instead of
paying the upload and npm-install cost on every fresh lease. Put both executable
names on the sandbox user's `PATH`; `$HOME/.local/bin` is checked explicitly
before `PATH`. Paperclip verifies runner build metadata, the selected PRP
transport capability, Codex startup, the provider-pack digest, exact harness
pins, Node compatibility, and packaged bridge digests before linking artifacts
into the run-specific runtime directory. A missing or incompatible executable falls back
to `PAPERCLIP_RUNNER_REMOTE_BINARY_PATH` and
`PAPERCLIP_RUNNER_REMOTE_CODEX_NPM_SPEC` (or
`PAPERCLIP_RUNNER_REMOTE_CODEX_PATH`) without changing the selected transport.
OpenCode and ACPX instead fall back only to
`PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH`; they never start a provider
process on the Paperclip host for a remote target.
The Daytona environment editor's **Configure image** action can create this
image without a separate container registry: install the executables in its
setup sandbox, finish setup, and Paperclip captures and promotes the resulting
Daytona snapshot for future leases.

### Hiding settings surfaces

`PAPERCLIP_HIDDEN_SETTINGS` takes keys from the registry in
`packages/shared/src/settings-visibility.ts`:

- Any instance settings page: `instance.profile`, `instance.environments`,
  `instance.access`, `instance.experimental`,
  `instance.plugins`, `instance.adapters` — removed from navigation and
  routing (the General page is the settings root and stays visible). Hiding
  `instance.access`, `instance.plugins`, or `instance.adapters` also floors
  their management endpoints with `403 settings_operator_managed`; hiding
  `instance.experimental` floors every experimental toggle write.
- Any Instance → General section: `instance.general.censorUsernameInLogs`,
  `instance.general.backupRetention`,
  `instance.general.feedbackDataSharingPreference`, `instance.general.uiTheme`,
  `instance.general.productName` (each also rejects value-changing writes via
  `PATCH /api/instance/settings/general`), plus the UI-only `instance.general.deploymentStatus` and `instance.general.signOut`.
- Any experimental toggle: `instance.experimental.<flagKey>` (e.g.
  `instance.experimental.enableSmokeLab`) — the card disappears and
  value-changing writes are rejected.
- All current and future experimental toggles: `instance.experimental.*`.
  Add `!instance.experimental.<flagKey>` entries to leave specific controls
  available. The server expands this policy against its own feature catalog,
  so new toggles stay hidden without an environment change. The Experimental
  page remains available. Exceptions only apply to the wildcard; an explicit
  hidden toggle or `instance.experimental` page restriction always wins,
  regardless of entry order. Unknown exceptions are logged and ignored.
- Any top-level company settings page: `company.members`, `company.invites`,
  `company.secrets`, `company.export`, `company.import` — removed from the
  settings sidebar, tab bar, and routing (the company General page is the
  settings root and stays visible). These are UI-visibility keys: the
  membership, invite, secret, and export APIs stay live for agents and
  integrations. `company.import` is the exception — hiding it also floors
  every company-import route with `403 settings_operator_managed`. On
  cloud-managed instances import is floored unconditionally with
  `403 cloud_managed`, independent of this variable.
- A single tab of the Secrets page: `company.secrets.vaults` (Provider
  vaults) and `company.secrets.proposals` (Proposals) — the tab disappears
  while the rest of the page stays up. UI-visibility only; the secret
  provider-config and proposal APIs stay live for agents and integrations.

- `workspaces.isolation` hides project execution-workspace policy, task and
  routine workspace selectors, pipeline workspace overrides, isolated re-issue
  actions, and the execution-workspace Configuration tab (including direct
  links). Workspace navigation, files, status, and runtime access stay available.
  This key only controls UI visibility: it does not disable isolation, change
  saved policies, or block APIs used by agents. New tasks and routine runs omit
  hidden draft overrides so the server applies the existing defaults. Tasks
  launched from a workspace or parent task keep that explicit context. Hide the two
  experimental isolation toggles separately when the operator manages them.
- `navigation.advanced` hides the "Legacy UI" and "Classic workspace" cards in
  Experimental settings. The standard look and workspace apply without changing
  saved choices: agents, too, are told that people see the standard workspace. It
  also hides the thumbs in chats, task threads and documents without deleting
  votes. The API stays the same.
  The sidebar shows Inbox, Projects, Tasks, Agents, Routines and Dashboard, which
  each person can still move, unpin and pin again, and the organization and
  account menus are shorter. On a person's first visit the pages they lack are
  added to their saved pins once; their own order and their other pins stay. The
  app opens with the person's own main agent, or with the Dashboard if they have
  none. Where Responsibilities is on, it still opens first, and the Dashboard row
  is fixed and leads to it, as in the full sidebar.
  Each agent has one page with an **Edit** sheet and an **Advanced** link at
  the bottom for administrators to reach the other pages. The agent list keeps
  search, names, status and the org chart. Every address still opens for whoever
  may open it, and no API request is refused.
- `routines.addWebhook` hides the "Add webhook" button in a routine's Edit
  window. Saved webhooks stay, and can still be opened, changed and removed. This
  key only controls UI visibility: the API still adds new webhooks.
  Both this setting and `navigation.advanced` take effect on the next page
  load. Open tabs keep their current menus until reloaded.
- `tasks.privacy` turns off new private work. The "Private task" choice on a
  new task, "Make private" on a task, and the private switch on an open project
  disappear, and every request that would make a task, project or channel
  private by its own mark returns `403 settings_operator_managed`, whoever sends
  it: a person, an agent, a plugin, or a product feature such as a responsibility
  conversation or a project skill's test run. Nothing of a refused request is
  saved, and an accepted plan with such a sub-task is refused whole. Only the
  first-run welcome chat stays private. Work that inherits privacy is unchanged:
  a task under a private task, handed off from a private chat, created by a run
  on a private task, or filed in or moved into a private project or channel is
  still private. Private work that already exists keeps its readers, and "Make
  public" still works. On a private task, a repeated private mark may come only
  with a title, a description or a move; send any other edit without it. A plan
  that was half made when the key was set is finished by sending it again
  without the private marks and with no other change; the sub-tasks that exist
  stay as they are. While the key is set, every accepted plan is saved whole or
  not at all, and a failed request on these routes is logged and reported without
  its text. The log also keeps only the type, code and stack frames of a database
  error, except where a log line quotes the error in words of its own.
  An archived private project is closed while the key is set: it takes no new
  task, no task moved into it, and no sub-task of a task in it. Such a request
  gets the same `403`, and an import that would file a task there is refused
  before it saves anything. An agent at work on an old task there cannot make a
  task that names no parent, because that task would be private too. It can still
  make one under an open task elsewhere, and that one is open. The old tasks there
  can still be read, changed, closed and moved out, and the project takes tasks
  again once it is out of the archive. What files there by itself stops and says
  so: a routine's run fails with the reason, a scheduled post is cancelled, and an
  email is not tried again.

Unknown keys are logged and ignored, so one list can be rolled across a fleet
of mixed app versions, and retired keys (like `instance.heartbeats`, whose
page was removed) can stay in an operator list without breaking older or
newer releases. With the variable unset nothing is hidden and behavior
is identical to earlier releases. Hiding a toggle does not change its value;
pair hiding with the desired default where it matters (for general settings,
see [Operator setting defaults](#operator-setting-defaults)).

For example, this allows only the Environments control and keeps the Plugins
settings page hidden:

```sh
PAPERCLIP_HIDDEN_SETTINGS='instance.plugins,instance.experimental.*,!instance.experimental.enableEnvironments'
```

`GET /api/health` returns the expanded concrete keys in `hiddenSettings`.
The UI and settings API use the same restrictions. Reads and same-value
echoes remain allowed; changing a hidden value returns
`403 settings_operator_managed`.

Older images that predate wildcard support ignore the wildcard and exceptions.
Keep their explicit hidden-toggle entries during an upgrade, or upgrade all
images before replacing an explicit list. Once every image supports this
syntax, the wildcard and its exceptions are sufficient. A recognized exception
without a wildcard has no effect.

### Operator setting defaults

`PAPERCLIP_SETTING_DEFAULTS` takes a JSON object whose fields come from the
registry in `packages/shared/src/setting-defaults.ts` (currently
`feedbackDataSharingPreference`, `reasoningDisplayDefault`, `uiTheme` and `productName`). The operator value substitutes for the
schema default at read time: any field whose effective value is still the
schema default resolves to the operator value, while an explicit non-default
user choice always wins. The overlay is never persisted, so unsetting the
variable restores stock behavior wherever a user has not chosen otherwise.
A client that writes back the full settings object it read does not persist
the operator value either: writing the operator value over a still-unchosen
field is treated as an echo of the overlay and the field stays unchosen.

Example: `PAPERCLIP_SETTING_DEFAULTS='{"feedbackDataSharingPreference":"allowed"}'`
defaults AI feedback sharing to allowed; pairing it with
`instance.general.feedbackDataSharingPreference` in `PAPERCLIP_HIDDEN_SETTINGS`
also hides the control and floors value-changing writes.

`uiTheme` is the id of a theme listed in the served page's `<meta name="paperclip-ui-themes" content="id:Label,id:Label">`
tag (the build supplies it). The server reads that tag and writes the list on `<html>` for the web app. A page without the
tag, or without an `<html>` tag, shows no Theme section and is served unchanged. A theme the page does not list counts as
none. Choosing Default in the Theme section stores no choice, so an operator `uiTheme` keeps applying.

`productName` is the name the instance shows for itself, 1 to 40 characters, with no control characters. A page that lists
themes (above) gets it in `<meta name="paperclip-product-name">`, right before the list tag, for the build to read, and
`/site.webmanifest` carries it (not in development mode). Any other page and its manifest are served unchanged. Saving an
empty field stores no name, so an operator `productName` keeps applying.

Example: `PAPERCLIP_SETTING_DEFAULTS='{"reasoningDisplayDefault":"folded"}'`
folds agents' reasoning in chats for everyone who has not set "Show reasoning"
for that agent. A person's own choice wins. Without it, reasoning shows Inline.

Unknown field names are logged and ignored (mixed-version fleet safe).
Malformed JSON or an invalid value for a known field refuses startup — policy
configuration fails closed.

### Managed sandbox reconciliation

Managed-config sandbox declarations reconcile the instance's Paperclip-marked
environment after its provider plugin becomes ready. Platform-owned stock can
advance before the first company exists; company-scoped stock bindings are
initialized when companies appear. This includes legacy marked rows that have
no stock baseline. Ordinary self-hosted reconciliation continues to preserve
operator modifications.

The internal `platformFullyManaged` assertion is reserved for deployment callers
that prevent operator edits. Other callers of `ensureManagedSandboxEnvironment`
leave it unset. Platform reconciliation requires the row's existing
`managedByPaperclip` ownership marker even when company bindings exist: a
tracking binding recorded for a skipped tenant-created row never authorizes
adopting it. Archived rows require a matching stock binding that records both
the archive status and Paperclip's archive token before automatic reactivation.
A token on the environment row alone is insufficient. An operator save removes
that token when reaffirming an archive. An archived row without a corroborating
binding stays preserved for individual operator review, including when it was
archived before the first company existed. Later tracking-only bindings do not
authorize its reactivation.

Re-running reconciliation with the desired declaration repairs stale managed
stock in place and is idempotent. It preserves environment identity, tenant
environment variables and unrelated metadata, and does not replace running
provider leases. Existing workspaces can therefore receive a separately
scheduled reconciliation rather than deleting their environments or leases.
An unmarked environment holding the declared name remains untouched. A
deliberately archived row remains archived; only Paperclip's own availability
archive can reactivate automatically.

Inspect the reconciliation's `action`, `stockStatus` and `updateAvailable`
outcomes when verifying an update. Writing the desired configuration or seeing
healthy HTTP responses alone does not prove that a database environment row
converged. Entry failures and skipped stock updates are logged while startup
continues degraded. Validate repeated empty-instance boots and the actual row
in deployment qualification; do not turn a performance check into a startup gate.

### Qualify a sandbox runtime before deployment

The image includes `/app/server/dist/qualify-sandbox-runtime.js`. Deployment
systems can run it without a database, network access or provider credentials:

```sh
node /app/server/dist/qualify-sandbox-runtime.js \
  --manifest /opt/paperclip-runner/provider-pack/provider-pack.json \
  --runner /app/packages/paperclip-runner/dist/bin/paperclip-runnerd < installed.json
```

The input has `installed` (`manifest`, hexadecimal `runnerSha256`, and `immutable`)
and an optional nonempty `providers` list (`{ "kind": "opencode" }` or
`{ "kind": "acpx", "agent": "claude" }`, for example). The deployment system
chooses its provider list. Omit the list to check OpenCode and every packaged
provider profile. The report records `allPackProviders: true` for that scope.
Core contains no hosting-provider policy.

The caller must collect the installed manifest and runner hash from the exact
sandbox snapshot under qualification, verify its files against that manifest,
and establish that the installation is protected against runtime writes before
asserting `immutable: true`. This command does not make those remote observations
itself. Its result is deployment evidence, not a signed grant or a replacement
for file-integrity verification.

The command uses the same compatibility check as task startup. Different pack
hashes remain compatible when their interface contract and selected provider
profiles agree. A different daemon binary, missing protected installation,
changed contract, or changed provider profile refuses qualification. Exit code
0 means compatible, 2 means incompatible, and 1 means invalid input or an
unavailable qualification. The JSON result records the manifests, daemon hash
and provider scope. Qualify the candidate before publishing or deploying it;
a refusal should leave the current deployment serving.

## Secrets

| Variable | Default | Description |
|----------|---------|-------------|
| `PAPERCLIP_SECRETS_MASTER_KEY` | (from file) | 32-byte encryption key (base64/hex/raw) |
| `PAPERCLIP_SECRETS_MASTER_KEY_FILE` | `~/.paperclip/.../secrets/master.key` | Path to key file |
| `PAPERCLIP_SECRETS_STRICT_MODE` | `false` | Require secret refs for sensitive env vars |

## Agent Runtime (Injected into agent processes)

These are set automatically by the server when invoking agents:

| Variable | Description |
|----------|-------------|
| `PAPERCLIP_AGENT_ID` | Agent's unique ID |
| `PAPERCLIP_COMPANY_ID` | Company ID |
| `PAPERCLIP_API_URL` | Paperclip API base URL (inherits the server-level value; see Server Configuration above) |
| `PAPERCLIP_API_KEY` | Short-lived JWT for API auth |
| `PAPERCLIP_RUN_ID` | Current heartbeat run ID |
| `PAPERCLIP_TASK_ID` | Issue that triggered this wake |
| `PAPERCLIP_WAKE_REASON` | Wake trigger reason |
| `PAPERCLIP_WAKE_COMMENT_ID` | Comment that triggered this wake |
| `PAPERCLIP_APPROVAL_ID` | Resolved approval ID |
| `PAPERCLIP_APPROVAL_STATUS` | Approval decision |
| `PAPERCLIP_LINKED_ISSUE_IDS` | Comma-separated linked issue IDs |

## LLM Provider Keys (for adapters)

| Variable | Description |
|----------|-------------|
| `ANTHROPIC_API_KEY` | Anthropic API key (for Claude Code adapter) |
| `OPENAI_API_KEY` | OpenAI API key (for Codex adapter) |
